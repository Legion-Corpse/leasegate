# LeaseGate

[![ci](https://github.com/Legion-Corpse/leasegate/actions/workflows/ci.yml/badge.svg)](https://github.com/Legion-Corpse/leasegate/actions/workflows/ci.yml) [![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**A gateway that stops AI agents from overspending, charging a card twice, or looping on paid tools.**

AI agents call tools: search APIs, payment APIs, anything with a side effect or a price. When an agent crashes and restarts, retries after a timeout, or gets stuck, it repeats those calls. LeaseGate sits between the agent and its tools and makes the repeats safe.

It is a serverless gateway on AWS for MCP (Model Context Protocol) tool calls, built on Lambda, DynamoDB transactions, API Gateway and CDK. Every `tools/call` passes five checks before it reaches a tool:

1. **Policy (Cedar, fail-closed):** may this agent call this tool with these arguments?
2. **Step journal:** has this step already run? Then return the recorded result instead of running it again.
3. **Spend cap (escrow leases):** can the tenant afford it? The cap holds under concurrency, with no lock server.
4. **Loop breaker:** is the agent repeating itself, even with reworded requests?
5. **Rate limit:** is this agent over its calls per minute? Checks 2 to 5 commit in one DynamoDB transaction.

| Result | Measured |
|---|---|
| Gateway overhead (warm, inside the Lambda, excluding the tool) | **28.9 ms p99**, 19.3 ms p50 on the deployed stack. The first version had a 58.1 ms p99 |
| Duplicate side effects under crash, retry and timeout chaos | LeaseGate: **0** in 7 fault scenarios on real AWS. A naive gateway with the same policy and budget check: **270 executions for 90 steps**, 61 duplicate charges after crashes, **$0.028 over a $0.50 cap** |
| Hard spend cap under concurrency (real DynamoDB) | $0.30 left in the budget, 20 concurrent runs wanting $0.40: **exactly $0.300000 spent, 50 calls refused** |
| Runaway loops | **20/20** stopped at call 6 on AWS. Offline: 86% of synthetic stuck agents caught, 0 false positives, but 0% of two kinds written after the rule was frozen ([where it fails](#loop-detection-what-works-and-what-doesnt)) |
| Real model, local | gemma3 4B through the bridge: crash and restart replayed 3 steps and charged once; the budget stopped it at exactly $0.02. It escaped the loop breaker by changing a date in every query |
| Cost | **~$0 idle**, about $7.30 per million calls (estimate below) |

Raw results for every number are in [`bench/results/`](bench/results/). How it works, and why: **[docs/DESIGN.md](docs/DESIGN.md)**.

![A local gemma3 agent books a flight, crashes after paying, restarts and gets the three steps replayed with one charge; a second agent is stopped by the spend cap at exactly $0.02](docs/demo.svg)

<sub>Real output of `demo/llm_agent.py` (`bench/results/llm-local-20261220T123904.json`), with the model's thinking time cut out.</sub>

```text
$ python demo/agent.py --local
run trip-1
  step 0 search       executed result 1 for flights SEA -> JFK, Dec 20
  step 1 add          executed 21300
  step 2 charge_card  executed charged 2130 cents
  -- agent crashed before step 3 --

restarting agent with the same run id

run trip-1
  step 0 search       replayed result 1 for flights SEA -> JFK, Dec 20
  step 1 add          replayed 21300
  step 2 charge_card  replayed charged 2130 cents        <- card charged once, not twice
  step 3 echo         executed Booked: SEA -> JFK, Dec 20, $21.30 hold
  closeRun: {'released_micros': 92800}

run loop-1 (agent stuck repeating one search)
  step 0..4 search    executed ...
  step 5 search       BLOCKED  -32005 more than 5 calls of the same shape within 600s
```

---

## Why it exists

| Failure | Without a gateway | With LeaseGate |
|---|---|---|
| Crash and restart | The agent re-sends "charge card" from step 1 | Completed steps return their recorded results; the tool is not called again |
| Lost response | A retry runs the side effect a second time | The retry gets the recorded result, or is refused while the outcome is unknown |
| Ambiguous timeout | A blind retry may charge twice | The step is `UNKNOWN` and refused until an operator resolves it (ran / didn't run) |
| Overspend under concurrency | 50 parallel runs each check "budget OK" and all proceed | The cap is a conditional-write invariant: `cap = available + Σ leased + Σ spent` |
| Runaway loop | The same paid API, thousands of times overnight | Breaker trips on the 6th call of the same shape in 10 minutes; tripped calls are never charged. Agents that vary their arguments are stopped by the spend cap |
| Over-broad tool access | Any agent can call any tool with any arguments | Per-agent Cedar policy, default deny; runs bound to their agent; unknown MCP methods refused |

---

## Architecture

```mermaid
flowchart LR
    A[AI agent<br/>MCP client] -- "SigV4-signed<br/>JSON-RPC" --> G[API Gateway<br/>HTTP API<br/>IAM auth + throttling]
    A -. "stdio MCP" .-> BR[leasegate-bridge] -. SigV4 .-> G
    G --> L[Gateway Lambda<br/>Python 3.12 · arm64<br/>Cedar in-process]
    L <-- "2 round trips:<br/>claim transaction, complete" --> D[(DynamoDB<br/>single table<br/>on-demand, PITR)]
    L -- "Lambda invoke / HTTPS" --> T[MCP tool server]
    D -- "Streams (settled + refunded steps)" --> S[Audit writer] --> B[(S3<br/>NDJSON by day)] --> Q[Athena]
    S -. failures .-> DLQ[SQS DLQ] -. alarm .-> SNS[SNS email]
    E[EventBridge<br/>every 15 min] --> R[Reclaimer<br/>returns abandoned leases,<br/>surfaces stuck steps]
    R <--> D
```

| Component | Service | Why this one |
|---|---|---|
| Ingress | API Gateway HTTP API | $1.00/M requests, built-in IAM auth and stage throttling |
| Identity | IAM / SigV4 | Agent = IAM role in the same account. No user pool to run, nothing to leak |
| Compute | Lambda, arm64, 512 MB | Graviton is cheaper per GB-second; 512 MB cut the p99 tail (see below); $0 idle |
| Policy | Cedar (`cedarpy`) inside the Lambda | Amazon's open-source policy language; no per-request fee, no network hop |
| State | DynamoDB on-demand, one table | Transactions and conditional writes are the correctness primitives |
| Audit | DynamoDB Streams → S3 → Athena | SQL over the full history; no cluster; queries capped at 1 GB scanned |
| Operations | CloudWatch alarms → SNS email | DLQ not empty; errors in the audit writer, reclaimer or gateway |
| IaC | AWS CDK (Python) | One-command deploy and teardown |

**Deliberately absent:** NAT Gateway, VPC, ElastiCache/Redis, RDS, OpenSearch, Amazon Verified Permissions, and LLM calls on the request path.

---

## Engineering story: measured versions

Every row was measured on the deployed stack with `bench/load.py` (2 closed-loop workers for 120 s, each call a fresh step) and `bench/insights.py`, which reads the gateway's own per-call log lines and the Lambda `REPORT` lines over the same window. Overhead is time inside the warm gateway handler minus time waiting on the tool. It excludes API Gateway, SigV4 and cold starts; the client columns include all of those. Target: p99 < 35 ms.

| Version | Change | DynamoDB round trips | Calls | Overhead p50 | p99 | Client p50 / p99 |
|---|---|---|---|---|---|---|
| v1 | Loop window as a separate write, 256 MB | 3 | 2,393 | 29.7 ms | **58.1 ms** (missed) | 158 / 3,149 ms |
| v2 | Loop window folded into the claim transaction | 2 | 2,780 | 19.5 ms | **31.0 ms** | 144 / 396 ms |
| v3 | Same code, 512 MB | 2 | 2,735 | 17.8 ms | **21.8 ms** | 142 / 3,132 ms |
| v4 | Review fixes (bugs 12–19) + shape-based loop detection; keep-alive client | 2 | 3,469 | 18.2 ms | **22.7 ms** | 69 / 83 ms |
| v5 | Second review: bridge fence map, close-before-charge, counter/timestamp regex | 2 | 3,246 | 20.2 ms | **25.3 ms** | 73 / 88 ms |
| v6 | Third review + batch review: bugs 20–42, 600 s loop window, alarms, PITR | 2 | 3,126 | 19.1 ms | **23.7 ms** | 75 / 103 ms |
| v6 + audit | Security-audit fixes 43–46 (no extra DynamoDB calls), measured as a control in the same hour as v7 | 2 | 3,160 | 19.0 ms | **24.4 ms** | 74 / 100 ms |
| v7a | Per-agent rate limit: one counter item per agent, a 4th item in the claim transaction | 2 | 2,740 | 19.7 ms | **39.5 ms** (missed) | 75 / 168 ms |
| v7 (live) | Counter split into 4 shards picked by a hash of (run, step) | 2 | 3,202 | 19.3 ms | **28.9 ms** | 74 / 93 ms |

- **v1 → v2 (−47% p99).** The hot path was claim-and-debit transaction, then loop-window update, then complete, all sequential. Moving the loop count into the transaction as a conditional third item removed a round trip. It also removed the refund a tripped breaker used to need, because a tripped call is now never claimed. The price: the window became fixed rather than sliding, so a loop that straddles a window boundary gets up to 10 calls through instead of 5.
- **v2 → v3.** On Lambda, more memory also means more CPU and network. The p90 → p99 tail nearly vanished, for about $0.09 more per million calls.
- **v3 → v4.** Independent reviews found 8 more bugs, each proven with a failing test first. The worst let a retried call charge a card twice through the bridge. Fixing them cost about 1 ms at p99. Switching the client to a keep-alive pool removed a per-call TCP+TLS handshake, which was the 3-second client tail.
- **v4 → v6.** Two more review rounds added a regex pass over string arguments and a few conditions, with no extra round trips. Each row is a single 120 s run. Two v6 runs a few hours apart, with no hot-path change between them, measured 27.4 and 23.7 ms p99, so differences of a few ms between v4, v5 and v6 are noise.
- **v6 → v7 (rate limit, +4.5 ms p99).** A per-agent counter is shared by all of an agent's runs, so two workers' claim transactions collided on it: DynamoDB reported 37 `TransactionConflict`s per run against 0 for the control, and each one cost a backoff and a retry at the tail. Splitting the counter into 4 shards changed nothing at first (39.4 ms twice, `insights-20261220T141236.json` and `insights-20261220T142238.json`). Logging the cancellation reasons showed every conflict still on a counter item. The shard came from `crc32(run#step)`, and CRC is linear: two runs whose ids differ in one character, at the same step, land on the same shard. The load workers run in lockstep: two such run ids shared a shard at 300 of 400 steps. With blake2b they share one about 1 time in 4, and p99 came back to 28.9 ms (bug 47). DynamoDB's own transaction p99 grew 1.5 ms with the extra item.
- **Cold start (v6):** 2 cold starts per run, about 240 ms of init each (Python, boto3, Cedar), from the gateway's `REPORT` lines. Each worker's first call took up to 1.7 s end to end, including assuming the agent role.

**Under overload** (4 workers, about 75 req/s offered, against a new account's 10 concurrent Lambda executions), the system shed load safely:
- the stage throttle answered HTTP 429;
- a throttled gateway Lambda answered HTTP 503;
- a throttled tool answered `-32006`: the call was refunded and was safe to retry.

The spend invariant held afterwards (`load-20261219T025037.json`, `load-20261219T025433.json`, then the `release_race` check).

### Loop detection: what works and what doesn't

Exact-match loop detection misses what stuck LLM agents do: reword, bump an "attempt 3" counter, add a timestamp. The deployed rule hashes a **shape**: retry counters and times of day are dropped from strings, and word order, case and filler words are ignored. Dates, IDs, hosts and amounts are kept. Detectors were compared offline (`bench/loops/eval.py`) on 720 labelled synthetic runs: 7 kinds of stuck agent and 11 kinds of healthy one (pagination, batch math, polling, ID lookups, URL crawls, date sweeps, daily reports, health checks, non-English queries…). k = 5:

| Detector | Recall | False-positive rate | DynamoDB items per call |
|---|---|---|---|
| Exact match (v1) | 0.29 | 0.00 | 1 |
| **Shape signature (deployed)** | **0.86** | **0.00** | 1 |
| SimHash LSH, 4 bands | 0.58 | 0.16 | 4 |
| Trigram cosine vs whole history (upper bound; needs a read) | 0.89 | 0.40 | n/a |

**Where it fails, published on purpose:**
- **Kinds written after the rule was frozen:** an agent that adds a fresh request id to every retry, and one that cycles synonyms ("find / look up / get me" × "cheap / budget / low-cost"). Shape catches **0%** of both. Only the cosine oracle catches them, and it also trips 40% of healthy runs.
- **Pace:** the first eval counted calls over a whole run, but the gateway counts per fixed window. With realistic gaps between calls, the original 60 s window caught **0%** of agents taking 15–40 s per turn. The window is now 600 s: 85% / 85% / 82% recall for fast / LLM-paced / slow agents, still 0 false positives. Polling tools get a per-tool `max_repeats`.
- **A real model escaped it.** Asked to find a fare that never appears, gemma3 searched 12 times, rewording each query and then changing a date ("…November 4th", "5th", …). Every call had a new shape, and no per-call signature can tell that apart from a legitimate date sweep. The spend cap is what bounds that agent. The breaker is the cheap first line for literal repetition, not the last one.

The traces are synthetic, so the comparison between detectors is the claim, not the absolute numbers. [Details](docs/DESIGN.md#loop-breaker).

---

## Testing

**137 tests** (pytest + moto + Hypothesis), run in CI with `cdk synth` and a local chaos pass. None need an AWS account.
- **Escrow protocol as a state machine (Hypothesis):** random interleavings of charges, refunds, closes, reclaims and budget changes across tenants and runs. After every step it checks the invariant, that no balance is negative, and that every "budget exhausted" was justified. Re-introducing an old bug makes it fail with a minimal counterexample.
- **Edge cases from four review passes and a security audit:** each found bug has its failing-first test. Examples: the bridge losing an HTTP response, unparseable bodies (non-UTF-8, `NaN`, 5,000-digit numbers), stale operator resolves, Cedar value forging, quadratic regex backtracking, tool fields that bypassed policy, throttling past botocore's retries.
- Every budget path under 16-thread contention, conflict retries, tenant and agent isolation, closed runs, refunds, the deadline check, the stale-step sweep, the audit writer, and botocore's retry token.

**Chaos harness** (`bench/chaos/harness.py`) injects faults, then checks the table and the mock tool's side-effect counters. It runs locally on moto, against the deployed stack (capped at 3 requests in flight by the account's 10-execution limit), or against a **naive gateway** (`--naive`). The naive gateway keeps the same IAM lookup, Cedar policy and budget check, but has no journal, no leases and no breaker, and its budget is check-then-debit.

| Scenario | Injection | Naive gateway (local, 30 runs) | LeaseGate local (30 runs) | LeaseGate on AWS (20 runs) |
|---|---|---|---|---|
| `duplicate_retries` | Every call sent 3× concurrently; every step must end `COMPLETED` | 270 executions for 90 steps | 90 executions for 90 steps | 60 executions for 60 steps, 0 left `UNKNOWN` |
| `kill_midrun` | Agent dies at a random step, restarts from 0 | 61 duplicate side effects, 30 mismatched replays | 0 duplicates, 0 mismatches | 0 duplicates, 0 mismatches |
| `upstream_timeout` | 1 call in 20 outlives the forward timeout | Retry re-sent blindly | `UNKNOWN`, blind retry refused | 1/1 held |
| `args_mismatch` | Same step re-sent with different args | 0/30 refused (both ran) | 30/30 refused | 20/20 refused |
| `runaway_loops` | Agent repeats one call forever | 0/30 stopped (each ran 50+ calls) | 30/30 stopped | 20/20 stopped at call 6 |
| `release_race` | `closeRun` races 5 in-flight charges | n/a (no leases) | Invariant holds | Invariant holds |
| `budget_race` | 30 runs × 10 calls against a $0.50 cap | **$0.528 spent**: $0.028 over the cap | Never over cap | $0.30 left: 50 refused, **$0.300000** spent |

The naive gateway isn't a straw man. Policy, identity and a per-call budget check is what a first version usually has; the race is in the gap between the check and the debit. LeaseGate's local `budget_race` spends less than the cap while refusing calls, because the rest sits in other open runs' leases until those runs close. That's the escrow trade-off: chunk size trades writes to the tenant row against money held by open runs. Results: `chaos-local-naive-20261219T133447.json`, `…133502.json` (small cap), `chaos-aws-20261219T182007.json`, `…182025.json` (small cap), `…182034.json` (invariant after the exhaustion run).

**The audit trail found what the chaos harness missed.** Running the Athena queries after an AWS chaos run listed steps waiting on an operator from `duplicate_retries`: 40 across 6 runs. The tool had run exactly once in each, so "executions per step" passed. But the winner's journal write had collided with its duplicates' in-flight transactions, and the step was left `UNKNOWN` (bug 42 in [DESIGN.md](docs/DESIGN.md#bugs-caught)). The scenario now checks the final state too.

**A real model, end to end.** `demo/llm_agent.py` drives gemma3 4B (Ollama, local, $0) as an MCP agent through `leasegate-bridge` on the local stack. The results are in `llm-local-20261219T135102.json`:
- **book:** crashed after 3 steps, restarted with the same run id. The model re-sent the same calls, all 3 replayed, and the card was charged once.
- **budget:** stopped by `-32002` at exactly 20,000 of 20,000 µ$.
- **loop:** escaped the breaker, as above.

AWS Free-plan accounts can't call Bedrock, which is why the model is local. The bridge was also driven through a full MCP session on AWS (`initialize`, `tools/list`, `tools/call`; `resources/list` refused).

---

## Cost

Estimates at us-east-1 on-demand list prices, checked when this was written. The deployment runs in ap-south-1, where prices differ slightly.

| Item | Unit price | Per gateway call | Per 1M calls |
|---|---|---|---|
| HTTP API | $1.00 / M requests | 1 request | $1.00 |
| Gateway Lambda (arm64, 512 MB, 33 ms measured p50) | $0.20 / M + $0.0000133 / GB-s | 1 invoke, 0.017 GB-s | ~$0.40 |
| Mock tool Lambda (128 MB, ~12 ms) | same | 1 invoke | ~$0.22 |
| DynamoDB writes | $0.625 / M WRU | ~9 WRU: claim + loop window + rate counter + debit transaction (4 items × 2), complete 1 | ~$5.63 |
| Streams → S3 → Athena | stream reads by Lambda are free; S3 PUT per batch | batched | ~$0.05 |
| **Total** | | | **≈ $7.30** |

A chunk draw (once per $0.10 of spend per run) adds a fifth transactional item, and large results make the `complete` write bigger than 1 KB. Point-in-time recovery adds about $0.20 per GB-month of table, which is cents at this size.

The transaction doubles the write cost of the claim and the debit. That buys "claimed if and only if paid". Folding the loop window into the transaction costs one more WRU per call (≈ $0.63/M) and saved ~27 ms at p99: latency bought with money, on purpose. The rate counter rides in the same transaction for the same reason: two more WRU (≈ $1.25/M), no extra round trip.

**Idle: about $0.** There are no always-on resources. The reclaimer runs every 15 minutes (about 2,900 invocations a month, inside the free tier). Logs are kept 7 days; audit objects expire after a year.

**Guardrails in the stack:**
- an AWS Budget alarm ($25/month, emails at $5/$15/$25);
- stage throttle at 50 req/s;
- Athena queries capped at 1 GB scanned;
- no Bedrock or other paid LLM calls anywhere.

---

## Quick start

**Prerequisites:** Python 3.12, Node.js 18+ (CDK CLI), an AWS account with credentials configured. Optional: Ollama with `gemma3:4b` for the LLM demo.

```bash
python -m venv .venv
.venv/Scripts/activate            # Windows; source .venv/bin/activate elsewhere
pip install -r requirements-lock.txt && pip install -e . --no-deps   # pinned; or pip install -e ".[dev]"

# Try it without AWS
python -m pytest
python demo/agent.py --local
python bench/chaos/harness.py --local
python bench/chaos/harness.py --local --naive    # the same faults against a naive gateway
python bench/loops/eval.py
python demo/llm_agent.py                          # needs Ollama running locally

# Deploy (bundles the Linux arm64 Cedar wheel automatically)
npx cdk bootstrap
npx cdk deploy -c alertEmail=you@example.com      # confirm the SNS email to receive alarms
export LEASEGATE_TABLE=<TableName output>

# Budgets are gateway accounting in micro-dollars, not your AWS bill
leasegate seed-budget --tenant demo --cap-usd 5
leasegate seed-budget --tenant bench --cap-usd 100

# Demo: crash mid-run, then restart with the same run id
python demo/agent.py --url <ApiUrl> --role-arn <LeaseGateDemoAgentArn> --run trip-1 --crash-after 3
python demo/agent.py --url <ApiUrl> --role-arn <LeaseGateDemoAgentArn> --run trip-1
python demo/agent.py --url <ApiUrl> --role-arn <LeaseGateDemoAgentArn> --run loop-1 --loop

# Operate
leasegate show-run demo/trip-1
leasegate resolve demo/trip-1 4 --not-ran     # after checking the tool side of an UNKNOWN step (or --ran)
leasegate adjust-budget --tenant demo --delta-usd 10
leasegate budget --tenant demo

# Measure and break it
python bench/chaos/harness.py --url <ApiUrl> --role-arn <LeaseGateBenchAgentArn> --table $LEASEGATE_TABLE
python bench/load.py --url <ApiUrl> --role-arn <LeaseGateBenchAgentArn> --workers 2 --seconds 120
python bench/insights.py --since 180

npx cdk destroy
```

**With a real MCP client** (Claude Code, Claude Desktop, Cursor, …), configure the bridge as a stdio MCP server. It signs each request with the agent's role, numbers the steps, fences calls whose outcome is unknown, and closes the run on exit when nothing is unresolved:

```bash
leasegate-bridge --gateway <ApiUrl> --role-arn <LeaseGateDemoAgentArn> --run my-run-1
```

---

## Repository layout

```
src/leasegate/
  handler.py        Lambda entry; request path; claim/refund orchestration; decision logs
  budget.py         Escrow leases: charge (with preconditions), refund, release/close, adjust
  journal.py        Step claims, outcomes, UNKNOWN, attempt-bound operator resolve
  breaker.py        Loop-window count per (run, call shape), inside the claim transaction
  similarity.py     Exact and shape signatures for calls
  policy.py         Cedar, fail-closed
  forward.py        Lambda-invoke and HTTPS transports; "never ran" (retryable or not) vs "maybe ran"
  client.py         SigV4 client with keep-alive; self-refreshing assumed-role sessions
  bridge.py         stdio MCP → gateway bridge with step fencing (leasegate-bridge)
  cli.py            seed-budget, budget, adjust-budget, show-run, resolve, release (leasegate)
  local.py          In-process stack for tests, demos and local chaos
  config/           gateway.json, policies/*.cedar
src/mock_mcp/       Deterministic MCP tool server with side-effect counters
src/audit/          Streams → S3 writer; reclaimer (leases + stuck steps)
infra/              CDK app (builds the Lambda bundle) and stack
bench/chaos/        Chaos harness (local, deployed, or against naive.py)
bench/loops/        Offline loop-detector evaluation (SimHash and cosine baselines live here)
bench/load.py       Closed-loop load test
bench/insights.py   Gateway-side latency and cold starts from CloudWatch Logs Insights
bench/queries/      Athena audit SQL
bench/results/      Raw JSON behind every number in this README
demo/agent.py       Scripted demo agent
demo/llm_agent.py   Local LLM (Ollama) agent through the bridge
docs/DESIGN.md      Request path, invariants, threat model, failure handling, bugs caught, review log
docs/demo.svg       Recording of demo/llm_agent.py (real output)
THREAT-MODEL.md     Principals, surfaces, invariants; what security reports are in and out of scope
requirements-lock.txt  Exact dependency versions for CI and the dependency audit
tests/              pytest + moto; test_edge_cases.py (review findings), test_escrow_properties.py (Hypothesis)
```

---

## Known limitations

- **Crash replay assumes the restarted agent repeats itself.** Replay is by (run, step). An agent that makes a different call at a replayed step gets `ARGS_MISMATCH` and must start a new run. Temperature-0 models did repeat in the demo; sampled ones may not.
- **Stateless MCP servers, JSON responses only.** `Mcp-Session-Id` isn't pinned across invocations, and upstream SSE isn't proxied.
- **Charged cost is the configured estimate,** not metered usage. Variable-cost tools (LLM tokens) would need reserve-then-settle: hold the maximum, refund the difference in `complete`.
- **One bridge per run.** Two bridges sharing a run id each keep their own step counter and fences.
- **Moving an agent to another tenant** while it has open runs leaves those runs refusing it (they're bound to tenant + agent). Their money returns at the next reclaimer sweep.
- **Results over 350 KB aren't kept.** The step completes and never re-runs, but a replay returns `-32007` instead of the result.
- **Up to one chunk per open run is held** until `closeRun` or the reclaimer (15 min idle, swept every 15 min).
- **A never-closed run restarted after 30 days** would re-run its expired completed steps. Refusing leases older than the retention period would close that gap.
- **The loop breaker is per run, and per shape.** An agent that varies a meaningful argument, or starts a fresh run for every call, is bounded only by the tenant's spend cap.
- **Trust boundaries are the account's.** Agent roles trust the account root, so any principal allowed `sts:AssumeRole` on them can act as an agent. An HTTP API has no resource policy, so other accounts are refused inside the gateway, after costing an invocation. Refusals aren't metered by the spend cap; the 50 req/s stage throttle is shared.
- **The per-agent rate limit doesn't protect the front door.** It counts `tools/call`s that reach the claim (600 a minute by default, `max_calls` per agent), in fixed windows, so up to 2× across a boundary. Policy refusals, replays and other methods aren't counted, and every request still uses the shared 50 req/s stage throttle and Lambda concurrency before the gateway can refuse it. One agent can still cause 429s for every tenant; a per-key front-door quota needs a REST API usage plan.
- **The HTTPS forward has a total deadline on the body only.** A tool server that trickles its headers can still hold a call until the Lambda's 20 s limit.
- **The audit trail isn't tamper-evident.** Rows are plain S3 objects (no Object Lock, no hash chain), and policy refusals live only in 7-day logs.
- **The reclaimer scans the table.** That's fine at portfolio scale; past a few GB, switch to the sparse GSI in [DESIGN.md](docs/DESIGN.md#design-decisions).
- **Single region.** Multi-region would need per-region budgets or a global allocator.
