# LeaseGate

[![ci](../../actions/workflows/ci.yml/badge.svg)](../../actions/workflows/ci.yml) [![license: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

**Stops AI agents from overspending, double-charging or looping on paid tools.**

LeaseGate is a serverless gateway on AWS for MCP (Model Context Protocol) tool calls. It runs on Lambda, DynamoDB transactions, API Gateway and CDK. Every `tools/call` passes four checks before it reaches a tool:

1. **Policy (Cedar, fail-closed):** may this agent call this tool with these arguments?
2. **Step journal:** has this step already run? Then return the recorded result instead of running it again.
3. **Spend cap (escrow leases):** can the tenant afford it? The cap holds under concurrency, with no lock server.
4. **Loop breaker:** is the agent stuck repeating itself, even with rephrased requests?

| Result | Measured on the deployed stack (ap-south-1, 2026-12-19) |
|---|---|
| Gateway overhead | **25.3 ms p99**, 20.2 ms p50 (first version: 58.1 ms p99) |
| Duplicate side effects under crash, retry and timeout chaos | **0**, in 7 fault scenarios on real AWS |
| Hard spend cap under concurrency (real DynamoDB) | $0.30 left in the tenant budget, 20 concurrent runs wanting $0.40: **exactly $0.300000 spent, 50 calls refused** |
| Runaway loops stopped | **20/20** (17 at call 6, 3 by call 10 across a window boundary); near-duplicate loops caught: **86%** vs 29% for exact match, 0 false positives on 640 labelled runs (offline eval) |
| Cost | **~$0 idle**; about $6 per million calls (estimate below) |

Raw results for every number are in [`bench/results/`](bench/results/). How it works, and why: **[docs/DESIGN.md](docs/DESIGN.md)**.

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
  step 5 search       BLOCKED  -32005 more than 5 identical calls within 60s
```

---

## Why it exists

Agents that call tools fail in ways that cost real money and are hard to undo:

| Failure | Without a gateway | With LeaseGate |
|---|---|---|
| Runaway loop | Agent calls the same paid API thousands of times overnight, rephrasing each time | Breaker trips on the 6th call of the same shape in 60 s; a tripped call is never charged |
| Crash and restart | Agent re-sends "charge card" from step 1 | Completed steps return their recorded results; the tool is not called again |
| Overspend under concurrency | 50 parallel runs each check "budget OK" and all proceed | The cap is a conditional-write invariant: `cap = available + Σ leased + Σ spent` |
| Over-broad tool access | Any agent can call any tool with any arguments | Per-agent Cedar policy, default deny; runs bound to their agent; unknown MCP methods refused |
| Ambiguous timeout | A blind retry may run a side effect twice | Step is `UNKNOWN` and refused until an operator resolves it (ran / didn't run) |

---

## Architecture

```mermaid
flowchart LR
    A[AI agent<br/>MCP client] -- "SigV4-signed<br/>JSON-RPC" --> G[API Gateway<br/>HTTP API<br/>IAM auth + throttling]
    A -. "stdio MCP" .-> BR[leasegate-bridge] -. SigV4 .-> G
    G --> L[Gateway Lambda<br/>Python 3.12 · arm64<br/>Cedar in-process]
    L <-- "2 round trips:<br/>claim transaction, complete" --> D[(DynamoDB<br/>single table<br/>on-demand)]
    L -- "Lambda invoke / HTTPS" --> T[MCP tool server]
    D -- "Streams (finished steps)" --> S[Audit writer] --> B[(S3<br/>NDJSON by day)] --> Q[Athena]
    S -. failures .-> DLQ[SQS DLQ]
    E[EventBridge<br/>every 6 h] --> R[Reclaimer<br/>returns abandoned leases,<br/>surfaces stuck steps]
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
| IaC | AWS CDK (Python) | One-command deploy and teardown |

**Deliberately absent:** NAT Gateway, VPC, ElastiCache/Redis, RDS, OpenSearch, Amazon Verified Permissions, and LLM calls on the request path.

---

## Engineering story: four measured iterations

Every row was measured on the deployed stack with `bench/load.py` (closed-loop workers, each call a fresh step) and `bench/insights.py`, which reads the gateway's own per-call log lines and the Lambda `REPORT` lines over the same window. Overhead = time inside the gateway minus time waiting on the tool. Target: p99 < 35 ms.

| Version | Change | DynamoDB round trips | Calls | Overhead p50 | **p99** | Client p50 / p99 |
|---|---|---|---|---|---|---|
| v1 | Loop window as a separate write, 256 MB | 3 | 2,393 | 29.7 ms | **58.1 ms** ❌ | 158 / 3,149 ms |
| v2 | Loop window folded into the claim transaction | 2 | 2,780 | 19.5 ms | **31.0 ms** ✅ | 144 / 396 ms |
| v3 | Same code, 512 MB | 2 | 2,735 | 17.8 ms | **21.8 ms** ✅ | 142 / 3,132 ms |
| v4 | Review fixes (bugs 12–19) + shape-based loop detection; keep-alive client | 2 | 3,469 | 18.2 ms | **22.7 ms** ✅ | **69 / 83 ms** |
| v5 (live) | Second review: bridge fence map, close-before-charge, counter/timestamp regex | 2 | 3,246 | 20.2 ms | **25.3 ms** ✅ | 73 / 88 ms |

- **v1 → v2 (−47% p99).** The hot path was claim-and-debit transaction, then loop-window update, then complete, all sequential. Moving the loop count into the transaction as a conditional third item removed a round trip. It also removed the refund a tripped breaker used to need, because a tripped call is now never claimed. The price: the window became fixed rather than sliding, so a loop that straddles a minute boundary gets up to 10 calls through instead of 5.
- **v2 → v3.** On Lambda, more memory also means more CPU and network. The p90 → p99 tail nearly vanished, for about $0.09 more per million calls.
- **v3 → v4.** A round of independent reviews found 8 more bugs, each proven with a failing test first (bugs 12–19 in [DESIGN.md](docs/DESIGN.md#bugs-caught); the worst let a retried call charge a card twice through the bridge). Fixing them cost about 1 ms at p99. Switching the client to a keep-alive pool removed a per-call TCP+TLS handshake, which was the 3-second client tail.
- **v4 → v5.** A second review round added a regex pass over string arguments and a few conditions. Overhead rose about 2 ms at p50 and p99. Run-to-run noise wasn't separated from the regex cost: one 120 s run per version.

**Under overload** (4 workers, about 75 req/s offered, against a new account's 10 concurrent Lambda executions), the system shed load safely:
- the stage throttle answered HTTP 429;
- a throttled gateway Lambda answered HTTP 503;
- a throttled tool answered `-32006`: the call was refunded and was safe to retry.

The spend invariant held afterwards (`load-20261219T025037.json` for the 120 s run, `load-20261219T025433.json` for the status-code split, then the `release_race` check).

### Loop detection: picking a detector with data

Exact-match loop detection misses what stuck LLM agents actually do: rephrase, bump an "attempt 3" counter, add a timestamp. Detectors were compared offline (`bench/loops/eval.py`) on 640 labelled synthetic runs: 7 kinds of stuck agent and 9 kinds of healthy one, including pagination, batch math, polling, ID lookups, URL crawls, date sweeps and non-English queries. k = 5:

| Detector | Recall | False-positive rate | DynamoDB items per call |
|---|---|---|---|
| Exact match (before) | 0.29 | 0.00 | 1 |
| **Shape signature (deployed):** retry counters and timestamps dropped; word order, case, filler ignored | **0.86** | **0.00** | 1 |
| SimHash LSH, 4 bands | 0.58 | 0.08 | 4 |
| Trigram cosine vs whole history (upper bound; needs a read) | 0.89 | 0.31 | n/a |

The deployed rule is the third version:
- **First version:** masked every number, giving a 35% false-positive rate. Pagination and batch math looked like loops.
- **Second version:** masked digits only inside strings. It looked perfect on the first test set, but a reviewer pointed out that the set had no string IDs. Once ID lookups, URL crawls and date sweeps were added, its false-positive rate was 33%.
- **Third version (deployed):** removes only what stuck agents actually vary: retry counters and timestamps. It scores the same on a held-out seed (960 runs).

It costs nothing extra, because it replaces the exact-match key. The traces are synthetic, so the comparison between detectors is the claim, not the absolute numbers. [Details](docs/DESIGN.md#loop-breaker).

---

## Testing

**82 tests** (pytest + moto) cover:
- every budget path and the invariant, under 16-thread contention;
- conflict retries;
- tenant and agent isolation;
- closed runs;
- a Cedar `forbid` that errors;
- refunds, the deadline check and the stale-step sweep;
- the bridge's step fencing;
- the audit writer and botocore's retry token.

They run in CI with `cdk synth` and a local chaos pass, and need no AWS account.

**Chaos harness** (`bench/chaos/harness.py`) injects faults, then checks the table and the mock tool's side-effect counters. It has two modes:
- **Local:** an in-process gateway on moto.
- **AWS:** the deployed stack, with real DynamoDB transactions, IAM and Lambda, capped at 3 requests in flight by the account's 10-execution limit.

| Scenario | Injection | Pass condition | Local (30 runs) | AWS (20 runs) |
|---|---|---|---|---|
| `duplicate_retries` | Every call sent 3× concurrently | One execution per step | ✅ 90 steps, 90 executions | ✅ 60 steps, 60 executions |
| `kill_midrun` | Agent dies at a random step, restarts from 0 | Earlier steps replayed, none re-run | ✅ 0 duplicates, 0 mismatches | ✅ 0 duplicates, 0 mismatches |
| `upstream_timeout` | 1 call in 20 outlives the forward timeout | `UNKNOWN`, blind retry refused | ✅ 2/2 held | ✅ 1/1 held |
| `args_mismatch` | Same step re-sent with different args | `ARGS_MISMATCH`, tool not called | ✅ 30/30 refused | ✅ 20/20 refused |
| `runaway_loops` | Agent repeats one call forever | Stopped by call 6, or by call 11 across a window boundary | ✅ 30/30 (28 at call 6, 2 at call 7) | ✅ 20/20 (17 at call 6, 3 at 9–10) |
| `release_race` | `closeRun` races 5 in-flight charges | Invariant holds | ✅ holds | ✅ holds |
| `budget_race` | 20–30 runs × 10 calls against a small cap | Never over cap; invariant holds | ✅ $0.50 cap, 30 runs: 197 refused, never over cap | ✅ $0.30 left (lowered with `adjust-budget`): 50 refused, $0.300000 spent, `available` = 0 |

In the local `budget_race`, only $0.206 of the $0.50 was spent while 197 calls were refused. The rest sat in other open runs' leases during the race and went back to the tenant when those runs closed. That is the escrow trade-off: chunk size trades writes to the tenant row against money held by open runs. Results: `chaos-local-moto-20261219T112439.json` and `…112526.json` (small cap); AWS: `chaos-aws-20261219T111815.json` and `…111833.json` (small cap).

The bridge was also driven through a full MCP session on AWS (`initialize`, `tools/list`, `tools/call`; `resources/list` refused), which is what any stdio MCP client sends.

---

## Cost

Estimates at us-east-1 on-demand list prices, checked when this was written. The deployment runs in ap-south-1, where prices differ slightly.

| Item | Unit price | Per gateway call | Per 1M calls |
|---|---|---|---|
| HTTP API | $1.00 / M requests | 1 request | $1.00 |
| Gateway Lambda (arm64, 512 MB, 34 ms measured p50) | $0.20 / M + $0.0000133 / GB-s | 1 invoke, 0.017 GB-s | ~$0.40 |
| Mock tool Lambda (128 MB, ~11 ms) | same | 1 invoke | ~$0.22 |
| DynamoDB writes | $0.625 / M WRU | ~7 WRU: claim + loop window + debit transaction (3 items × 2), complete 1 | ~$4.38 |
| Streams → S3 → Athena | stream reads by Lambda are free; S3 PUT per batch | batched | ~$0.05 |
| **Total** | | | **≈ $6.05** |

A chunk draw (once per $0.10 of spend per run) adds a fourth transactional item, and large results make the `complete` write bigger than 1 KB.

The transaction doubles the write cost of the claim and the debit. That buys "claimed if and only if paid". Folding the loop window into the transaction costs one more WRU per call (≈ $0.63/M) and saved ~27 ms at p99: latency bought with money, on purpose.

**Idle: about $0.** There are no always-on resources. Logs are kept 7 days; audit objects expire after a year.

**Guardrails in the stack:**
- an AWS Budget alarm ($25/month, emails at $5/$15/$25);
- stage throttle at 50 req/s;
- Athena queries capped at 1 GB scanned;
- no Bedrock or other LLM calls in tests, chaos or benchmarks.

---

## Quick start

**Prerequisites:** Python 3.12, Node.js 18+ (CDK CLI), an AWS account with credentials configured.

```bash
python -m venv .venv
.venv/Scripts/activate            # Windows; source .venv/bin/activate elsewhere
pip install -e ".[dev]"

# Try it without AWS
python -m pytest
python demo/agent.py --local
python bench/chaos/harness.py --local
python bench/loops/eval.py

# Deploy (bundles the Linux arm64 Cedar wheel automatically)
npx cdk bootstrap
npx cdk deploy -c alertEmail=you@example.com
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

**With a real MCP client** (Claude Code, Claude Desktop, Cursor, …), configure the bridge as a stdio MCP server. It signs each request with the agent's role, numbers the steps and closes the run on exit:

```bash
leasegate-bridge --gateway <ApiUrl> --role-arn <LeaseGateDemoAgentArn> --run my-run-1
```

---

## Repository layout

```
src/leasegate/
  handler.py        Lambda entry; request path; claim/refund orchestration; decision logs
  budget.py         Escrow leases: charge (with preconditions), refund, release/close, adjust
  journal.py        Step claims, outcomes, UNKNOWN, operator resolve
  breaker.py        Loop-window count per (run, call shape), inside the claim transaction
  similarity.py     Exact and shape signatures for calls; SimHash for the offline comparison
  policy.py         Cedar, fail-closed
  forward.py        Lambda-invoke and HTTPS transports; "never ran" vs "maybe ran"
  client.py         SigV4 client with keep-alive; self-refreshing assumed-role sessions
  bridge.py         stdio MCP → gateway bridge with step fencing (leasegate-bridge)
  cli.py            seed-budget, budget, adjust-budget, show-run, resolve, release (leasegate)
  local.py          In-process stack for tests, demo and local chaos
  config/           gateway.json, policies/*.cedar
src/mock_mcp/       Deterministic MCP tool server with side-effect counters
src/audit/          Streams → S3 writer; reclaimer (leases + stuck steps)
infra/              CDK app (builds the Lambda bundle) and stack
bench/chaos/        Chaos harness (local or deployed)
bench/loops/        Offline loop-detector evaluation
bench/load.py       Closed-loop load test
bench/insights.py   Gateway-side latency from CloudWatch Logs Insights
bench/queries/      Athena audit SQL
bench/results/      Raw JSON behind every number in this README
demo/agent.py       Scripted demo agent
docs/DESIGN.md      Request path, invariants, failure handling, bugs caught, review log
tests/              pytest + moto
```

---

## Known limitations

- **Stateless MCP servers, JSON responses only.** `Mcp-Session-Id` isn't pinned across invocations, and upstream SSE isn't proxied.
- **Charged cost is the configured estimate,** not metered usage. Variable-cost tools (LLM tokens) would need reserve-then-settle: hold the maximum, refund the difference in `complete`.
- **Results over 350 KB aren't kept.** The step completes and never re-runs, but a replay returns `-32007` instead of the result. Spill to S3 if tools need it.
- **Up to one chunk per open run is held** until `closeRun` or the reclaimer (15 min idle, sweep every 6 h).
- **A never-closed run restarted after 30 days** would re-run its expired completed steps. Refusing leases older than the retention period would close that gap.
- **The loop breaker is per run.** An agent that starts a fresh run for every call is bounded only by the tenant's spend cap.
- **The reclaimer scans the table.** That's fine at portfolio scale; past a few GB, switch to the sparse GSI in [DESIGN.md](docs/DESIGN.md#design-decisions).
- **No LLM-in-the-loop demo yet.** AWS Free-plan accounts can't invoke Bedrock, so the bridge was verified with a scripted MCP session.
- **Single region.** Multi-region would need per-region budgets or a global allocator.
