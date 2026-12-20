# LeaseGate design

The README covers what LeaseGate does and the measured results. This document covers how it works and why. It is written so that every claim points at code or at a test.

- [Request path](#request-path)
- [Escrow-lease spend caps](#escrow-lease-spend-caps)
- [Step journal and crash replay](#step-journal-and-crash-replay)
- [Runs: ownership, closing, reuse](#runs-ownership-closing-reuse)
- [Loop breaker](#loop-breaker)
- [Policy](#policy)
- [Threat model](#threat-model)
- [Failure handling](#failure-handling)
- [Data model](#data-model)
- [Bugs caught](#bugs-caught)
- [Design decisions](#design-decisions)
- [Review log](#review-log)

---

## Request path

```mermaid
sequenceDiagram
    autonumber
    participant Ag as Agent
    participant GW as Gateway Lambda
    participant DB as DynamoDB
    participant T as MCP tool server

    Ag->>GW: tools/call {name, arguments, _meta: {run, step}}
    GW->>GW: IAM caller → agent, tenant (same account only); validate run ≤ 256 chars, step ≤ 999,999
    GW->>GW: Cedar authorize(agent, tool, {cost, args}); any error → deny
    GW->>DB: ONE transaction: Put STEP (if absent) + loop window +1 (if under limit) + debit LEASE (if open, ours, funded)
    alt STEP already exists
        GW->>DB: Get STEP
        alt COMPLETED, same args, same agent
            GW-->>Ag: stored result (_meta.leasegate/replayed = true)
        else IN_FLIGHT / UNKNOWN / different args
            GW-->>Ag: -32003 step conflict
        end
    else loop window full
        GW-->>Ag: -32005 loop detected (nothing claimed or charged)
    else lease too low
        GW->>DB: ONE transaction: Put STEP + loop window +1 + draw chunk (or the shortfall) from BUDGET + top up LEASE
        Note over GW,DB: tenant short → -32002; run closed or another agent's → -32001; nothing written
    end
    GW->>GW: less than ~15 s left (forward + journal write, worst case) in this invocation? refund, -32006
    GW->>T: Forward (timeout, no retries, idempotency key)
    alt tool certainly didn't run (throttled, refused, missing, never connected)
        GW->>DB: ONE transaction: delete our STEP + loop window −1 + refund
        GW-->>Ag: -32006 retry the same step, or -32008 if the refusal is permanent
    else timeout / ambiguous failure
        GW->>DB: STEP → UNKNOWN
        GW-->>Ag: -32004 needs reconciliation
    else answered
        GW->>DB: STEP → COMPLETED (+ outcome, cost, 30-day TTL)
        GW-->>Ag: result
    end
```

The hot path is **two DynamoDB round trips**: the claim transaction and the completion write. Everything the gateway decides is logged as one JSON line (`event: call | replay | refuse`, with run, step, agent, tenant, tool and the reason), so "why was this refused?" is a Logs Insights query.

**A step is claimed if and only if it is paid for.** The journal write and the debit commit in one transaction. The refund paths delete the claim and return the money in one transaction too. One deliberate exception: a refund that keeps failing leaves the step `IN_FLIGHT` and charged, rather than risk running the tool twice. `leasegate resolve` settles it.

**Allowed methods:** `tools/call`, `initialize`, `ping`, `tools/list` (filtered to registered tools), `notifications/initialized` and `notifications/cancelled` (without an `id`), and `leasegate/closeRun`. Everything else (`resources/*`, `prompts/*`, `sampling/*`, …) is refused, because it would bypass policy and budget.

**Errors** follow JSON-RPC and come back with HTTP 200, because MCP clients treat a 4xx or 5xx as a transport failure and retry blindly.

| Code | Meaning | Agent should |
|---|---|---|
| `-32001` | Policy denied / unknown agent / unregistered tool / run closed or owned by another agent | Not retry |
| `-32002` | Tenant budget exhausted | Stop the run |
| `-32003` | Step conflict: `IN_FLIGHT`, `UNKNOWN`, or `ARGS_MISMATCH` | Back off; `ARGS_MISMATCH` means the agent isn't deterministic |
| `-32004` | Upstream outcome unknown | Wait for reconciliation |
| `-32005` | Loop detected | Stop or change approach |
| `-32006` | Nothing ran, nothing charged (tool throttled, budget contention, not enough Lambda time left) | Retry the same step |
| `-32007` | (inside a replayed result) The tool ran, but its result wasn't kept | Don't re-run; the side effect happened |
| `-32008` | Nothing ran, nothing charged, and the tool server refused it for good (missing, forbidden, malformed) | Not retry |
| `-32009` | Nothing ran, nothing charged: the agent is over its per-agent rate limit | Retry the same step after `data.retry_after_s` |
| `-32601` / `-32602` / `-32603` | Method not allowed / invalid params / internal error | Not retry |

---

## Escrow-lease spend caps

**The problem:** One tenant has many concurrent runs, and the budget is a single DynamoDB item. If every call decrements that item, it becomes a hot key and every concurrent transaction on it conflicts. Sharding the counter doesn't fix it: once the budget is split across N items, no single conditional write can enforce `sum(shards) ≤ cap`.

**The approach:** Treat the budget like an escrow account.

```
TENANT#acme       / BUDGET   available = 4_700_000 µ$   ← touched once per chunk
RUN#acme/r-91     / LEASE    remaining =    62_000 µ$   ← touched on every call
RUN#acme/r-92     / LEASE    remaining =    18_500 µ$
```

- **Fast path (most calls):** debit the run's own lease, on the condition that `remaining ≥ cost`, the run is still open and it belongs to this tenant and agent. It never touches the tenant row.
- **Slow path (once per chunk):** in one transaction, subtract a chunk (default $0.10) from `available` (condition: `available ≥ chunk`) and add it to the lease. If the tenant has less than a chunk left, draw only the **shortfall** (`cost − lease.remaining`), conditioned on the lease balance it just read. That way the last cents stay usable even when part of them already sits in this run's lease (`test_shortfall_draw_uses_money_already_in_the_lease`).
- **Release:** `closeRun`, or the reclaimer for leases idle 15+ minutes, sets the lease's `remaining` to 0, conditioned on the value it just read, and adds that amount back to `available` in the same transaction. A charge that lands in between changes `remaining`, so the release fails its condition and retries. Release and charge can't double-count.
- **Contention:** `TransactionConflict` and throttling cancellations are retried with jittered backoff, and checked *before* any condition failure in the same response (see bug 9). They are never reported as "budget exhausted".
- **Changing a cap:** `leasegate adjust-budget` moves `cap` and `available` together. Lowering is refused if it would take `available` below zero: money already leased stays leased.

**Invariant (asserted in unit tests and after every chaos scenario, local and on AWS):**

```
cap = available + Σ lease.remaining + Σ lease.spent
```

| Operation | available | remaining | spent |
|---|---|---|---|
| Fast-path charge `c` | 0 | −c | +c |
| Draw `g`, charge `c` | −g | +g − c | +c |
| Refund `c` (tool never ran) | 0 | +c | −c |
| Release `r` | +r | −r | 0 |
| Adjust cap by `d` | +d | 0 | 0 (and `cap` +d) |

`available` only decreases under a condition that keeps it ≥ 0, so spend can never exceed the cap. On real DynamoDB, with the tenant budget lowered to $0.30 left (`adjust-budget`) and 20 concurrent runs wanting $0.40, 50 calls were refused, `available` ended at exactly 0 and $0.300000 was spent (`bench/results/chaos-aws-20261219T111833.json`). **The trade-off:** up to one chunk per open run sits in leases, unavailable to other runs until it's released. Chunk size trades writes to the tenant row against money held up.

---

## Step journal and crash replay

Every tool call carries `_meta: {"leasegate/run": "<run id>", "leasegate/step": <n>}`. The journal key is `RUN#<tenant>/<run> / STEP#<n:06d>`, so agents pick run ids freely without colliding with another tenant's. The item stores a SHA-256 of the canonical `{tool, arguments}`, the agent, the cost and a random **attempt id**.

```mermaid
stateDiagram-v2
    [*] --> IN_FLIGHT: claim + charge (one transaction)
    IN_FLIGHT --> COMPLETED: tool answered (result kept, or a not-retained marker if over 350 KB)
    IN_FLIGHT --> UNKNOWN: timeout / ambiguous failure
    IN_FLIGHT --> UNKNOWN: reclaimer sweep (every 15 min), if still IN_FLIGHT 2 min after it started
    IN_FLIGHT --> [*]: refund (upstream certainly didn't run)
    UNKNOWN --> COMPLETED: leasegate resolve --ran (stays charged, never runs again)
    UNKNOWN --> [*]: leasegate resolve --not-ran (refund + delete in one transaction)
    COMPLETED --> COMPLETED: replay returns stored outcome
```

**Why not "exactly-once"?** When a tool succeeds but its response is lost, the gateway cannot know what happened. Claiming exactly-once would hide a Two Generals problem. LeaseGate makes the ambiguity explicit: the step becomes `UNKNOWN` and is refused until an operator checks the tool and resolves it, either `--ran` or `--not-ran`. The forwarded call carries an idempotency key, so tools that deduplicate can absorb a retry. The guarantee is **idempotent execution with deterministic crash replay**:
- a completed step never runs twice while it's retained (30 days);
- an unresolved step never runs again until an operator resolves it.

Only `COMPLETED` steps carry a TTL, so time alone never turns an ambiguous step into a re-run (bug 14).

**The attempt id** stops a stale attempt from finishing a step that has since been resolved and retried: `complete` and `mark_unknown` are conditional on it (bug 7).

**Operator resolution is bound to an attempt too.** `leasegate resolve` reads the step, then applies `--ran` or `--not-ran` only if the step still has the attempt id it read. Two operators, or one script run twice, can't delete the claim of a retry that started in between. An `IN_FLIGHT` step younger than 2 minutes may still be running, so resolving it needs `--force`. A `--result-file` must be a real outcome (`{"result": …}` or `{"error": {"code": <int>, …}}`, at most 350 KB), or every replay would return a malformed response.

**Lost responses on the claim itself** can't double-charge. botocore fills in a `ClientRequestToken` for every `TransactWriteItems` call and resends the same token on its own retries, and DynamoDB treats a repeated token as the same transaction (`test_boto_reuses_its_client_request_token_on_retries`).

**The bridge** (`leasegate-bridge`) numbers steps for MCP clients that know nothing about LeaseGate:
- A step number is used up only when the gateway journaled something at it: a result, a tool's own JSON-RPC error (also a recorded outcome), an unresolved claim, or another call's entry (`ARGS_MISMATCH`). Refusals that write nothing (policy, budget, loop, rate limit, `-32006`, `-32008`, invalid params) leave it free, so a restarted agent's numbering matches. The two kinds of error are told apart by a marker: every error the gateway itself produces carries `"leasegate/gateway": true` in `error.data`, and a tool's error doesn't (bug 34).
- A call whose outcome isn't known is **fenced** to its step for the rest of the session. That covers an unresolved step (`-32004`, or `-32003` `IN_FLIGHT`/`UNKNOWN`) and a transport failure, where the gateway may have run the call and the answer was lost. Sending that call again goes to the same step, where it replays or keeps being refused. It never lands on a fresh step where it would run a second time (bugs 12 and 20). A recorded outcome lifts the fence. `ARGS_MISMATCH` lifts it too: another call holds the step, so this one isn't there. A refusal the gateway only gives after finding the step empty (budget, loop, rate limit, `-32008`) proves the call didn't run, but the step stays reserved for it. Its number is used up, and the call has to run there for a restarted agent to number the same way. It no longer counts as unknown, though, so the run can still be closed (bug 35).
- On exit, the bridge closes the run only if nothing is fenced. Otherwise it leaves the run open and says so: an operator resolves the steps and the agent restarts with the same run id.
- Calls go out one at a time, in the order the client sends them; parallel tool calls are serialized.

---

## Runs: ownership, closing, reuse

- **Owned by tenant and agent.** The first draw writes `tenant` and `agent` onto the lease. Every later debit is conditioned on both, so another agent of the same tenant can't spend from the run, replay its results or close it (`test_another_agent_of_the_same_tenant_cannot_use_the_run`).
- **Closed for good.** `closeRun` returns the lease and sets `closed`. If the run never charged, it writes an empty closed lease, which holds no money and so may expire with the journal's 30-day retention. A closed run still replays its completed steps (a restarted agent can read what happened), but every new charge fails its condition: run ids can't be reused (`test_closed_run_replays_but_never_runs_again`).
- **Abandoned runs.** The reclaimer returns their money but does *not* close them, so a crashed agent can restart the run hours later and still replay it.
- **Refunds into a closed run** (a `resolve --not-ran` after `closeRun`) land in its lease and go back to the tenant at the next reclaimer sweep. The call itself can't be retried on a closed run.
- **Known gap:** a run that was never closed, and is restarted after its completed steps' 30-day TTL, would run those steps again. The fix, refusing runs whose lease is older than the retention period, is listed under limitations.

---

## Loop breaker

The breaker counts calls of the same **shape** per run, in fixed 10-minute windows, and trips on the 6th. A tool can have its own limit (`max_repeats` in `gateway.json`), e.g. a status poller. The count is a conditional `ADD` on a `WINDOW#<shape>#<bucket>` item inside the claim transaction. That makes it free in round trips, and a tripped call is never claimed or charged.

**Shape, not exact match.** A stuck LLM agent rarely repeats itself byte for byte. It rephrases, bumps "attempt 3" to "attempt 4", or adds a timestamp. `leasegate.similarity.shape_signature` drops what such an agent varies:
- inside strings, retry counters (`attempt 3`, `try #4`) and times of day. Dates stay, so a daily report isn't a loop.
- case, punctuation, word order and filler words.

Every other number stays, because IDs, paths, dates, hosts, amounts and pages are usually the payload.

### Per-agent rate limit

Each agent may make `max_calls` tool calls per fixed 60 s window (600 by default, set per agent in `gateway.json`). The count is one more conditional `ADD` in the claim transaction, on `AGENT#<tenant>/<agent>#<shard>` / `RATE#<bucket>`, so a refused call (`-32009`, with `retry_after_s`) is never claimed or charged, and a refund takes its count back. The step `Put` is the first item, so a replay is answered even when the agent is over its limit.

The counter is split into 4 shards, chosen by a hash of (run, step), with limits that add up to `max_calls`. One counter made concurrent runs of the same agent collide in their transactions (+15 ms at p99; see the README's engineering story and bug 47). A retried step keeps its shard, so its refusal is stable. The price is that an agent can be refused a little before `max_calls` when one shard fills first.

What it doesn't do: requests reach API Gateway's shared 50 req/s throttle and a Lambda before the counter sees them, so it protects the tools and the table from one agent, not the front door.

### Choosing the rule offline

The comparison is in `bench/loops/eval.py`. It uses 720 synthetic episodes: 7 kinds of stuck agent and 11 kinds of healthy one, threshold k = 5.

| Detector | Recall (stuck runs caught) | False positives (healthy runs tripped) | Counter items per call |
|---|---|---|---|
| Exact match (v1) | 0.286 | 0.000 | 1 |
| Shape v1: every number masked | 0.857 | 0.350 (first, 5-kind test set) | 1 |
| Shape v2: digits masked inside strings | 0.857 | 0.333: every ID lookup, URL crawl and date sweep | 1 |
| **Shape v3: only retry counters and times dropped (deployed)** | **0.857** | **0.000** | 1 |
| SimHash LSH over trigrams, 4 bands | 0.575 | 0.161 | 4 |
| Trigram cosine vs whole history (upper bound, not deployable in one round trip) | 0.893 | 0.402 | n/a |

**Each version was caught by a better test set.**
- v1's false positives were pagination and batch arithmetic.
- A reviewer pointed out that v2's test set had no string IDs. Adding ID lookups, URL crawls, date sweeps and non-English queries exposed its false positives.
- A third review proved that v3's first regex removed whole ISO dates and the last octet of an IP before `:port`. Daily reports and per-host health checks collided. Both are now healthy kinds in the eval, and the regex keeps dates and addresses (bug 29).

### Where it fails

**Kinds written after the rule was frozen:**

| Held-out stuck kind (recall) | Shape (deployed) | SimHash LSH | Cosine oracle |
|---|---|---|---|
| Fresh request id on every retry (`"request_id": "4821930571"`) | 0.00 | 0.10 | 1.00 |
| Synonym rephrasing ("find / look up / get me" × "cheap / budget / low-cost") | 0.00 | 0.05 | 0.65 |
| False positives on the 11 healthy kinds | 0.00 | 0.16 | 0.40 |

Only the cosine oracle catches them, and it also trips 40% of healthy runs and needs the run's whole history on every call.

**Pace.** The first eval counted calls over a whole run, but the deployed rule counts per fixed window. Replaying the same episodes with realistic gaps between calls:

| Window (5 per window) | Fast agent, 1–3 s/call | LLM turn, 4–12 s/call | Slow agent, 15–40 s/call | False positives |
|---|---|---|---|---|
| 60 s (v1–v5) | 0.825 | 0.714 | **0.000** | 0.000 |
| **600 s (deployed)** | 0.850 | 0.846 | 0.818 | 0.000 |

A 60-second window can't see an agent that takes 20 seconds per turn. That is what an LLM on a CPU, or a big model under load, looks like. Widening the window costs nothing, because it's the same single counter item. The risk it adds is legitimate long polling, which is what the per-tool `max_repeats` is for.

**A real model.** `demo/llm_agent.py` runs gemma3 4B through the bridge. Asked to find a fare that never appears, it searched 12 times and rephrased each query. Then it began adding a date that changed every time ("…November 4th", "5th", …). Every call had a distinct shape, so the breaker never tripped (`bench/results/llm-local-20261219T135102.json`). Changing a meaningful argument is exactly what a date sweep does, and no per-call signature can tell the two apart.

What bounds that agent is the spend cap. The breaker catches literal and near-literal repetition cheaply, inside the transaction. Agents that vary their arguments are stopped by money, not by pattern matching.

**Limits of the evidence.** The traces come from a generator, so the absolute numbers describe that generator. The comparison between detectors, and the failure kinds above, are what transfers.

**Fixed windows** are the price of doing this inside the transaction: it can't read the count back or reset it. A loop that straddles a window boundary gets up to 10 calls through instead of 5. That's still a hard bound, and the chaos harness checks it.

---

## Policy

Policies are plain Cedar, loaded at cold start. The snippet below is illustrative; the shipped policies are in `src/leasegate/config/policies/default.cedar`.

Cedar skips a policy whose evaluation errors, which for a `forbid` means the request would be **allowed**. LeaseGate therefore denies whenever Cedar reports any error.

**Agent arguments become Cedar values with three rules:**
- **Whole floats become Longs,** so `amount_cents == 0` also matches `0.0`.
- **Other floats and nulls become strings,** because Cedar can't represent them. A numeric comparison on them errors, and an error denies. An equality test on them is simply false, so write float conditions as ranges.
- **Argument keys that start with `__` are refused.** Cedar's JSON format reads `{"__entity": …}` and `{"__extn": …}` as typed values, so an agent could forge `principal` or an `ip(...)` value (bug 28).

```cedar
// Research agents may read, never write.
permit (principal == Agent::"research-agent", action == Action::"call", resource)
when { resource in [Tool::"search", Tool::"fetch_url"] };

// The billing agent may charge, but only small, non-negative amounts.
permit (principal == Agent::"billing-agent", action == Action::"call", resource == Tool::"charge_card")
when { context.args has amount_cents && context.args.amount_cents >= 0 && context.args.amount_cents <= 5000 };

// No single call may cost more than $0.50.
forbid (principal, action, resource) when { context.cost_micros > 500000 };
```

Agents (role → name, tenant), tools (cost, server) and servers live in `src/leasegate/config/gateway.json`. A tenant name may not contain `/`, the key separator.

Policy is checked before replay. Tightening a policy therefore also blocks replays of steps it would now deny. That's fail-closed on purpose.

Config is validated at cold start. Every tool must name a known server and have a non-negative integer cost, and `max_repeats` must be a positive integer. A typo then fails the deploy's first call, not a call that was already claimed and charged.

---

## Threat model

| Actor | Trusted for | Not trusted for | What enforces it |
|---|---|---|---|
| Agent (an IAM role in the account) | Its identity, via SigV4 | Its arguments, run ids, step numbers, retry behaviour, honesty about outcomes | Cedar on every call; tenant-scoped keys; runs bound to tenant + agent; spend cap; parse limits |
| Tool server | Doing the work it's asked | Touching gateway state | Its IAM role can only update `MOCKFX` items (`dynamodb:LeadingKeys`) |
| Operator (CLI with table access) | Resolving `UNKNOWN` steps and adjusting budgets | Not racing other operators | Attempt-bound conditional writes; a refusal on young `IN_FLIGHT` steps |
| Another AWS account | Nothing | Anything | `EXPECTED_ACCOUNT_ID` is required, so a missing value fails at cold start instead of letting every account in |

**Accepted risks, recorded under limitations in the README:**
- The agent roles trust the account root. Any principal in the account that may call `sts:AssumeRole` on them can act as that agent.
- An HTTP API has no resource policy. Signed callers from other accounts are refused by the gateway, but only after they have cost an API Gateway request and a Lambda invocation.
- Every refusal still costs a request. Spend caps meter tool calls, not traffic, and the 50 req/s stage throttle is shared by all agents: one agent, or a flood from another account, can cause 429s for every tenant. The per-agent rate limit caps tool calls past the claim, not requests at the stage, and there is no reserved concurrency.

---

## Failure handling

| Failure | What happens | Where |
|---|---|---|
| Tool throttled, not ready, connection never opened | Refund + `-32006`; the retry runs it | `forward.py` (`UpstreamNotExecuted`) |
| Tool Lambda missing or access denied; HTTPS tool rejects the request's method, size or media type (HTTP 405/413/415) | Refund + `-32008`: retrying would loop forever, uncharged and invisible to the breaker | `forward.py` |
| HTTPS tool answers 401/403/404 | `UNKNOWN`: an MCP server's handler may return those after acting, so they aren't proof it didn't run (bug 39) | `forward.py` |
| DynamoDB throttles past botocore's retries | `-32006`; nothing was written | `budget._transact` |
| Tool times out or the connection drops mid-request | `UNKNOWN`, `-32004`, refused until resolved | `handler.py` |
| Result over 350 KB | `COMPLETED` with a not-retained marker; replays get `-32007`, never a re-run | `journal.complete` |
| Journal write fails after the tool ran | Agent gets the result; step marked `UNKNOWN` so blind retries are refused | `handler.py` |
| Gateway Lambda would time out mid-call | Checked before forwarding against the worst case: 2 s connect + 3 s forward + 3 DynamoDB attempts × 3 s + 1 s ≈ 15 s, under a 20 s function timeout. With less left: refund + `-32006` | `handler.py` (`min_remaining_ms`) |
| Gateway Lambda dies anyway | Step stays `IN_FLIGHT`; the next sweep (every 15 min) marks it `UNKNOWN` once it is 2 min old, which puts it in the audit trail | `audit/reclaim.py` |
| Malformed, deeply nested or non-UTF-8 JSON; NaN/Infinity; numbers past Python's digit limit; oversized run id or step; unexpected exception | JSON-RPC error (`-32700`, `-32602`, `-32603`), never an HTTP 500 that clients retry forever, and nothing charged | `handler.py` |
| Audit batch keeps failing | Bisected, retried 3×, then its shard position goes to an SQS dead-letter queue, and an alarm emails within 5 min. The DLQ holds the position, not the records: replay within the stream's 24 h retention | `infra/stack.py` |
| Background job or gateway crashes | CloudWatch alarms on `Errors` for the audit writer, reclaimer and gateway (refusals aren't errors) | `infra/stack.py` |

---

## Data model

One table: `pk` / `sk` string keys, on-demand capacity, point-in-time recovery, Streams `NEW_AND_OLD_IMAGES` and TTL on `ttl`. The old images exist so that deleting an unsettled step is an audit event.

| pk | sk | Attributes | Notes |
|---|---|---|---|
| `TENANT#<t>` | `BUDGET` | `cap`, `available` | Never expires |
| `RUN#<t>/<run>` | `LEASE` | `tenant`, `agent`, `remaining`, `spent`, `expires_at`, `closed` | Never TTL'd while it holds or held money: deleting it would destroy money and allow run-id reuse. An empty lease written by `closeRun` before any charge expires after 30 days |
| `RUN#<t>/<run>` | `STEP#<n:06d>` | `state`, `args_hash`, `attempt`, `agent`, `tenant`, `tool`, `cost`, `result`, `error`, `started_at`, `ended_at`, `window`, `ttl` | `ttl` (30 days) only once `COMPLETED`; `window` names the loop-breaker item, so `resolve --not-ran` can take the count back |
| `RUN#<t>/<run>` | `WINDOW#<shape>#<bucket>` | `hits`, `ttl` | Loop-breaker count for one fixed window (`bucket = now // 600`); expires two windows later |
| `AGENT#<t>/<agent>#<shard>` | `RATE#<bucket>` | `hits`, `ttl` | One of 4 shards of the agent's rate-limit count (`bucket = now // 60`); expires two windows later |
| `MOCKFX` | `<t>/<run>#<n:06d>` | `calls` | Mock tool's side-effect counter. One constant partition, so IAM pins the mock with `StringEquals` on `dynamodb:LeadingKeys`: the tool server can't touch budgets or journals |

All of a run's items share a partition, so `leasegate show-run <tenant/run>` is a single `Query`.

**Audit rows** (S3, NDJSON by day, queried with Athena) record step transitions: `COMPLETED` and `UNKNOWN` from new images, and `REFUNDED` from deletions of `IN_FLIGHT`/`UNKNOWN` steps, which are refunds and `resolve --not-ran`. Each row carries its attempt id and `seq`: the stream's record time and sequence number, zero-padded so the pair sorts as a string. A step can have several rows, so the queries in `bench/queries/audit.sql` keep the row with the highest `seq` per (run, step) and count `COMPLETED` and `UNKNOWN` as charged. Ordering by timestamps instead broke ties within a second and mixed two clocks (bug 36). A step is reported on the day it started; the scans look back a week further than they report, because a resolve can land days later. Policy, budget and loop refusals aren't steps; they are in the gateway's decision log, kept for 7 days.

**IAM:**
- The gateway gets item-level actions only: `GetItem`, `PutItem`, `UpdateItem` and `DeleteItem`. No `Scan`, no batch writes.
- The reclaimer gets `Scan`, `GetItem` and `UpdateItem`.
- The audit writer only reads the stream and puts to `audit/*`.

---

## Bugs caught

Found while building this, through tests, chaos runs and independent design reviews. Each has a regression test.

1. **An erroring Cedar `forbid` allowed the call.** Cedar ignores a policy whose evaluation errors. A `forbid` comparing an argument that arrived as a string vanished, and the `permit` won. **Fix:** deny on any diagnostic error. **Test:** `test_erroring_forbid_denies_instead_of_being_skipped`.
2. **Run ids leaked across tenants.** Journal keys were `RUN#<run>`, so tenant B sending tenant A's run id and step got A's stored result as a "replay". **Fix:** every key is `RUN#<tenant>/<run>`. **Test:** `test_tenants_with_the_same_run_id_are_isolated`.
3. **The journal and the charge were separate writes.** A step could be claimed and then fail to pay (budget exhausted), leaving a claimed, unpaid step that blocked the run. Or it could be paid and never claimed. **Fix:** the claim and the debit commit in one transaction. An earlier version of this entry said boto3's retries could double-charge. Review showed they can't, because botocore resends the same `ClientRequestToken`. The code path built for that case was unreachable and was deleted, and the test now pins the botocore behaviour instead: `test_boto_reuses_its_client_request_token_on_retries`.
4. **Transaction conflicts were reported as "budget exhausted".** Real DynamoDB cancels concurrent transactions on the same item with `TransactionConflict`. **Fix:** inspect `CancellationReasons`; retry conflicts with backoff. **Test:** `test_transaction_conflicts_are_retried_not_reported_as_exhaustion`.
5. **Pass-through bypassed every check.** Any MCP method other than `tools/call` went straight to the tool server. **Fix:** allowlist only. **Test:** `test_only_safe_methods_pass_through`.
6. **(Test infrastructure, not a product bug.) The test double lied about concurrency.** Under threads, moto lost 200 µ$ between the budget and the lease. Real DynamoDB is atomic per request; moto isn't thread-safe. **Fix:** `AtomicRequests` serializes each request (the DynamoDB model), so tests exercise interleaving without false failures.
7. **A stale attempt could overwrite a retried step.** After an operator resolved a step and the agent retried it, a slow first attempt finishing late would have written its outcome over the new one. **Fix:** `complete`/`mark_unknown` are conditional on the attempt id. **Test:** `test_stale_attempt_cannot_finish_a_reclaimed_step`.
8. **The bridge renumbered steps after transport errors.** It advanced the step counter on transport errors and retryable responses, so a restarted agent's numbering diverged from the journal. **Fix:** a step number is consumed only when the call settles. **Test:** `test_bridge_keeps_step_number_when_call_did_not_settle`.
9. **A conflict could be misread as a tripped breaker.** With the loop count inside the claim transaction, DynamoDB can cancel with `TransactionConflict` on one item and `ConditionalCheckFailed` on another in the same response. **Fix:** retryable codes are checked before any condition. **Test:** `test_conflict_next_to_a_failed_precondition_is_retried`.
10. **Throttled tool calls counted as loop repeats.** A call refunded because the tool never ran still counted in its loop window. **Fix:** the refund transaction also decrements the window. **Test:** `test_refunded_calls_do_not_count_towards_the_loop_breaker`.
11. **(A tuning finding, not a code bug.) A tight timeout under load turned into `UNKNOWN` steps.** In the first chaos run, 16 contending threads made the mock exceed a 0.5 s forward timeout. The gateway behaved correctly: no duplicates, blind retries refused. But it showed the forward timeout must sit well above the tool's p99 under load.
12. **The bridge turned a retry of an `UNKNOWN` call into a new step, charging the card twice.** It treated `-32004` and `-32003` as settled. A lost response made step 0 `UNKNOWN`, the MCP client retried, and the retry went out as step 1, which ran. **Fix:** while a step is unresolved, the same call keeps its step number; only a different call moves on. **Test:** `test_bridge_never_turns_a_retry_of_an_unknown_call_into_a_new_step`.
13. **A Lambda timeout after the claim left a charged step `IN_FLIGHT` forever, invisible.** The DynamoDB retries plus the forward timeout could exceed the 10 s function timeout. **Fix:** refuse to forward without enough time left (refund + `-32006`), and have the reclaimer mark steps still `IN_FLIGHT` after 2 minutes as `UNKNOWN`. **Tests:** `test_too_little_lambda_time_left_refunds_instead_of_risking_a_stuck_step`, `test_reclaimer_surfaces_steps_a_dead_gateway_left_in_flight`.
14. **TTL let ambiguous steps expire into a re-run.** Every claim carried the 30-day TTL, so an `UNKNOWN` step quietly disappeared and the next retry ran the tool. **Fix:** TTL is set only when a step completes. **Test:** `test_unfinished_steps_conflict_until_resolved`.
15. **Money stranded in a run's own lease.** The fallback draw asked the tenant for the whole cost, ignoring what the lease already held. A tenant with $0.09 left could be refused a $0.06 call. **Fix:** draw only the shortfall, conditioned on the lease balance. **Test:** `test_shortfall_draw_uses_money_already_in_the_lease`.
16. **Runs weren't bound to an agent, and closing didn't close.** Another agent of the same tenant could replay a run's results, spend from it or close it. Calls after `closeRun` reopened the lease. **Fix:** the lease records its agent and a `closed` flag, both checked inside the charge condition. **Tests:** `test_run_is_bound_to_its_agent`, `test_closed_run_never_spends_again`.
17. **Bad input became an HTTP 500, which the bridge retried forever.** Examples: a 3,000-character run id (DynamoDB key limit) or deeply nested JSON (`RecursionError`). **Fix:** bounded run id and step, and a catch-all that returns JSON-RPC errors. **Tests:** `test_oversized_run_or_step_is_invalid_params`, `test_unexpected_errors_and_deep_json_are_jsonrpc_errors_not_500s`.
18. **"Never sent" was recorded as "maybe ran".** An unsupported target or a connection that never opened marked the step `UNKNOWN` and kept the charge. **Fix:** classify them as not executed: refund and retry. **Test:** `test_unsupported_or_unreachable_target_is_not_executed`.
19. **Audit rows near midnight landed in the wrong day.** A batch was filed under its first row's date. **Fix:** group rows by their own day. **Test:** `test_audit_rows_go_to_their_own_day`.

**Third review round.** Bugs 20–33 below were found by four independent reviewers and a two-model council. Each was proven with a failing test before it was fixed; the tests are in `tests/test_edge_cases.py` unless named.

20. **A lost HTTP response still let the bridge charge twice.** Bug 12's fence covered `-32004`, but not a transport failure. Example: the gateway ran `charge_card`, then API Gateway returned a 504. The next, different call took the step and got `ARGS_MISMATCH`, which moved the counter on. The resend of the charge then ran on a fresh step. A transient `-32603` on a fenced call also lifted its fence. **Fix:** a transport failure fences the call, only a result lifts a fence, and refusals that journal nothing don't use up a step. **Test:** `test_bridge_lost_http_response_then_other_call_then_retry_charges_once`.
21. **"Budget exhausted" while the lease held the money.** A concurrent draw or refund on the same run could top up the lease between the failed fast path and the chunk draw. The agent got `-32002`, which tells it to stop the run. **Fix:** if the lease can now pay, retry the fast path. **Tests:** `test_refund_racing_a_low_tenant_draw_is_not_reported_as_exhaustion`, plus the Hypothesis state machine's justified-refusal check.
22. **A free tool was refused on a new run** when the tenant had less than one chunk left. **Fix:** a zero-cost call opens the lease without a draw. **Test:** `test_free_call_on_a_new_run_needs_no_budget`. The Hypothesis machine finds this one by itself when the old code is swapped back in.
23. **Three inputs still reached an HTTP 500 or a charged step:**
    - a non-UTF-8 base64 body (decoded outside the `try`);
    - a number literal past Python's 4,300-digit limit;
    - `NaN`, which was accepted, charged and forwarded as invalid JSON.
    **Fix:** decode inside the `try`, reject non-standard constants, and catch `ValueError`. **Test:** `test_unparseable_bodies_are_parse_errors_and_charge_nothing`.
24. **`resolve` wasn't bound to what the operator saw.** A stale second `--not-ran` deleted the claim of a retry that was running, so the tool ran for free and unjournaled. `--not-ran` on a live `IN_FLIGHT` step let the client's duplicate run the tool twice. **Fix:** both resolutions are conditional on the attempt id read, and young `IN_FLIGHT` steps need `--force`. **Tests:** `test_stale_resolve_cannot_delete_a_newer_attempt`, `test_resolve_refuses_a_young_in_flight_step`.
25. **`resolve --ran --result-file` stored any JSON,** so every replay of that step returned a malformed JSON-RPC response or `-32603`. **Fix:** validate the outcome's shape and size. **Test:** `test_resolve_ran_rejects_a_result_file_that_is_not_an_outcome`.
26. **DynamoDB throttling past botocore's retries returned `-32603` ("don't retry")** although nothing was written. **Fix:** map it to `-32006`. **Test:** `test_top_level_throttling_is_retryable_not_internal`.
27. **The audit double-counted and lost refunds.** A step that went `UNKNOWN` and then `COMPLETED` was summed twice, and a `--not-ran` deletion never reached S3. **Fix:** the stream carries old images, deletions of unsettled steps become `REFUNDED` rows, and the queries keep the latest row per step. **Test:** `test_audit_writer_and_reclaim`.
28. **Agents could forge Cedar values** with `{"__entity": …}` or `{"__extn": …}` in their arguments. The shipped policies weren't affected, but any policy comparing arguments to `principal` or using `ip()` was bypassable. **Fix:** refuse `__` keys. **Test:** `test_agents_cannot_forge_cedar_entities_or_extensions`.
29. **The loop signature removed whole dates and the last octet of an IP before `:port`,** so a daily report tripped the breaker on day 6. **Fix:** remove only times of day, and only after a non-digit. **Test:** `test_shape_keeps_dates_hosts_and_ports`.
30. **`adjust-budget` could apply twice** if its response was lost and botocore retried. **Fix:** conditioned on the cap it read. **Test:** `test_adjust_cannot_apply_twice_from_a_stale_read`.
31. **The time reserve before forwarding was 7 s;** the real worst case is about 15 s. **Fix:** compute it from the client timeouts, and raise the function timeout to 20 s.
32. **The 60 s loop window was blind to LLM-paced agents:** 0% recall at 15–40 s per call. **Fix:** a 600 s window, chosen in the eval (see [Loop breaker](#loop-breaker)).
33. **Permanent "never ran" failures told clients to retry forever,** for example a missing function or AccessDenied. **Fix:** refund and return `-32008`. (The first version also counted HTTP 401/403/404 as "never ran"; bug 39 took that back.) **Test:** `test_permanent_upstream_refusal_is_refunded_and_not_retryable`.

**Batch review.** A Gemini review of the round-3 diff found 8 more (34–41), and querying the audit trail in Athena found the last one (42), which the chaos harness's pass condition had never checked.

34. **A tool's own JSON-RPC error desynchronized the bridge.** The gateway journals it as the step's outcome, but the bridge only advanced on a `result`, so the next call reused the step and got a spurious `ARGS_MISMATCH`. A tool error that happened to use `-32004` would have been fenced forever, and an empty response crashed the bridge. **Fix:** gateway errors carry a marker; an error without it is a recorded outcome, whatever its code. **Test:** `test_bridge_treats_a_tools_own_error_as_a_settled_step`.
35. **Fences that could never lift.** A call fenced after a lost response, then refused for budget or loop, stayed fenced, so `closeRun` was skipped forever. One whose step was taken by another call was wedged. **Fix:** `ARGS_MISMATCH` lifts the fence. A budget or loop refusal turns it into a reservation that doesn't block `closeRun`. The first fix lifted the fence outright, and Gemini's check of the fixes caught the hole that left: the step stayed empty while the call later ran on a new one, so a restarted agent would have run it at the old step a second time. **Test:** `test_bridge_lifts_a_fence_once_the_gateway_finds_the_call_absent_from_its_step`.
36. **Audit ordering by clock.** A refund and the retry that followed in the same second tied, and the Lambda's clock was compared with the stream's. **Fix:** order by the stream's own time, then its sequence number, which is only ordered within a shard. Rows written before the change fall back to their end time. **Test:** `test_audit_keeps_stream_order_and_ignores_expired_and_non_step_items`.
37. **A run closed mid-draw was reported as "budget exhausted"** instead of closed. **Fix:** a lease that changed since the fast path failed means retry. **Test:** `test_run_closed_during_the_draw_is_refused_as_closed_not_as_exhausted`.
38. **`resolve --not-ran` left the call in the loop count.** With `max_repeats: 1`, the retry the operator just allowed was refused as a loop for 10 minutes. **Fix:** the step records its window item, and the refund takes the count back. **Test:** `test_resolve_not_ran_takes_back_the_loop_count`.
39. **HTTP 401/403/404 were treated as proof the tool never ran.** A handler can return those after acting, so a refund could let a retry run twice. **Fix:** only framing errors (405/413/415) count; the rest are `UNKNOWN`. **Test:** `test_only_framing_http_errors_count_as_not_executed`.
40. **Input checks with holes:**
    - `max_repeats: true` passed validation, then failed every call to that tool.
    - A result file could hold `NaN` or a boolean error code.
    - The size check measured the file, not the stored (ASCII-escaped) JSON, so it could exceed DynamoDB's item limit.
    - A `forward_timeout_s` too big for the function timeout made the deadline check refund every call, and zero, negative or boolean values passed.
    **Fix:** all four are checked at load or resolve time.
41. **The client gave up before the Lambda did.** A 15 s client timeout against a 20 s function turned a slow success into a "lost response". **Fix:** 30 s, API Gateway's own limit.
42. **Duplicate retries left steps that ran marked `UNKNOWN`.** When three copies of a call arrive at once, the losers' claim transactions are still in flight on the step item when the winner writes its outcome. DynamoDB answers that write with `TransactionConflictException`, which botocore doesn't retry. The gateway then marked the step `UNKNOWN`. The tool had run exactly once and the agent had its result, so the chaos check (executions per step) passed, but an operator would have had to resolve about 1 in 9 duplicated steps: 40 across 6 AWS runs. **Fix:** retry the conditional write on that code (it's bound to the attempt id, so retrying is safe), and the chaos scenario now also requires every step to end `COMPLETED` (0 left `UNKNOWN` on AWS after the fix). **Test:** `test_completing_a_step_retries_past_a_duplicates_transaction`.
43. **A regex that backtracked quadratically.** The loop breaker's counter pattern had two adjacent `\s*` around an optional `no.`/`#`. On a long run of spaces with no digit after it, Python tried every split: 20 KB of whitespace took 11 s, and one 200 KB argument would have held the gateway until its 20 s timeout. That happened before the claim, so nothing was charged and the spend cap never stopped it. **Fix:** one `\s*` per gap (same matches, linear time), and requests over 1 MB are refused before parsing. **Test:** `test_shape_signature_is_linear_on_long_whitespace`.
44. **Fields that Cedar never saw reached the tool.** The gateway forwarded the agent's whole `params` and `_meta`, and policy and the args hash covered only `arguments`. A tool server that read a business value from `_meta` would let an agent get around a rule like `amount_cents <= 5000`. **Fix:** forward only `name`, `arguments`, `progressToken` and the gateway's idempotency key. **Test:** `test_only_what_policy_saw_is_forwarded`.
45. **A tool server could forge the gateway's marker.** A tool error carrying `data["leasegate/gateway"]` was journaled as is, so the bridge read a settled step as unresolved on every replay and never closed the run. **Fix:** strip the key from tool errors before journaling. **Test:** `test_tool_server_cannot_forge_the_gateway_marker`.
46. **The HTTPS forward timeout was per socket operation.** A server sending one byte every few seconds could hold the call to the Lambda limit, leaving the step `IN_FLIGHT`. **Fix:** a total deadline on the body read. The header phase is still bounded per operation only. **Test:** `test_https_body_read_has_a_total_deadline`.
47. **Rate-limit shards chosen with crc32 didn't spread.** Found by the load test before release: sharding the per-agent counter left p99 at 39 ms and the conflict count unchanged. CRC is linear, so runs whose ids differ in one character usually map to the same shard at the same step (300 of 400 steps in the test), and lockstep workers kept colliding. **Fix:** blake2b. **Test:** `test_runs_in_lockstep_spread_over_rate_shards`.

---

## Design decisions

| Decision | Alternative | Why |
|---|---|---|
| Escrow leases | Sharded counters, Redis `DECRBY` | Sharding breaks the hard cap. Redis means always-on cost, a VPC and NAT |
| Claim + debit in one transaction | Separate journal write and charge | Never a step without payment or payment without a step |
| Loop count inside that transaction, fixed windows | Separate sliding-window write | One fewer round trip (p99 58 → 31 ms) and tripped calls are never charged; costs a looser bound at window edges |
| Shape signature for loops | Exact match; SimHash; embeddings | Tripled recall at zero extra cost and 0 false positives on 720 labelled runs; embeddings would put a network call on the hot path, and the cosine oracle trips 40% of healthy runs |
| 600 s loop window, per-tool `max_repeats` | 60 s window; a per-run cap | Same single item; catches slow agents (0 → 82% recall at 15–40 s per call); polling tools get their own limit |
| Spend cap as the backstop for loops | Smarter per-call similarity | A real model evaded every per-call signature by varying a meaningful argument; only money bounds that |
| `UNKNOWN` state + operator `resolve` | "Exactly-once" claims | Honest about the Two Generals problem; ambiguity goes to a person with the facts |
| Deny on any Cedar error | Trust `allowed` | Cedar skips erroring policies, which turns a broken `forbid` into an allow |
| Cedar in-process | Amazon Verified Permissions | Same language, no per-request fee, no network hop on the hot path |
| SigV4 / IAM identity | Cognito JWT, API keys | Agents on AWS already have roles; nothing to manage or leak |
| Tenant-scoped keys, agent-bound runs | Global run ids | Agents choose run ids, so they can't be trusted to be unique or private |
| Bridge-side fencing of unresolved steps | A server-side fence item per call hash | Same safety for MCP clients without an extra transactional write on every call |
| 30-day TTL on completed steps + periodic scan | Sparse GSI on open leases | Simpler at portfolio scale. The upgrade path is a `KEYS_ONLY` sparse GSI on an `open` flag, set at the first draw and removed on release, so fast-path charges cause no GSI writes |
| JSON-RPC errors over HTTP 200 | HTTP 4xx/5xx | MCP clients parse JSON-RPC errors; an HTTP error surfaces as a transport failure |
| Mock tool for tests and benchmarks; a local LLM for the demo | Real LLM in every test | Tests stay deterministic and free; `demo/llm_agent.py` shows a real model (Ollama, $0) going through the bridge |

---

## Review log

After the first deployment, the whole repo went through independent reviews. Three were separate AI reviewers, each told to prove its claims with failing tests where it could: a correctness review, an edge-case interrogation, and a hiring-manager read. A two-model review council also took part. Findings were weighed rather than applied wholesale:

| Finding | Verdict | Why |
|---|---|---|
| Bridge double-charges on retry of an `UNKNOWN` call | **Fixed** (bug 12) | Proven with a failing test; flagged by all reviewers |
| Lambda timeout strands `IN_FLIGHT` steps | **Fixed** (bug 13) | Proven |
| TTL on unresolved steps; stranded lease money; run/agent binding; closed runs reopen | **Fixed** (bugs 14–16) | Proven |
| HTTP 500s, misclassified "never sent", audit partitioning, broad IAM, no audit DLQ, no decision logs | **Fixed** (bugs 17–19, IAM, DLQ, `refuse` log line) | Proven or verified by reading |
| Real reconciliation instead of `reset` | **Fixed** | `leasegate resolve --ran / --not-ran` |
| "Refund needs an explicit ClientRequestToken" | **Rejected** | botocore already injects and reuses one; pinned by a test |
| Server-side fence item for `UNKNOWN` call hashes | **Rejected** in favour of the bridge fix | Would add a transactional write to every call for clients that ignore `-32004` |
| Near-duplicate loop detection | **Built**, after an offline comparison | See [Loop breaker](#loop-breaker) |
| Second review: shape v2 trips on string IDs, URLs and dates; the eval set never contained them | **Fixed** | Added 4 healthy kinds; the rule now drops only counters and timestamps (0.333 → 0.000 false positives) |
| Second review: bridge fence bypassed by `arguments: null` vs `{}`, and by A → B → A | **Fixed** | Arguments normalized as the gateway does; every unresolved call stays fenced for the session (`test_bridge_fences_an_unknown_call_even_after_other_calls`) |
| Second review: `closeRun` before the first charge left the run open | **Fixed** | Writes a closed, empty lease (`test_close_before_first_charge_still_closes`) |
| Anomaly detection on traffic, LLM-written policies, cost forecasting | **Rejected** | No real traffic to learn from; weakens a fail-closed story; nothing to forecast |
| Unreachable "own attempt" branch, unused `granted` attribute, k6 script, duplicate query file, `http://localhost` target | **Deleted** | Dead or speculative code |

**Third round.** Four independent reviewers ran in parallel: correctness (using the Karpathy guidelines), a grill-style edge-case interrogation, security and AWS Well-Architected, and a hiring-manager read. A council of two Gemini models and Claude ran alongside them, with a Gemini judge. Findings that came up from more than one reviewer were the most trustworthy:

| Finding | Raised by | Verdict |
|---|---|---|
| Bridge charges twice after a lost HTTP response | correctness, grill, council | **Fixed** (bug 20) |
| False `BudgetExhausted` when the lease can pay | correctness, grill, council (both models) | **Fixed** (bugs 21–22) |
| Parse paths that still return HTTP 500 or charge | correctness, grill, security, council | **Fixed** (bug 23) |
| `resolve` not attempt-bound; accepts live `IN_FLIGHT` steps; any JSON as a result | grill, council | **Fixed** (bugs 24–25) |
| Audit double counts, misses refunds; "2 min" vs a 6 h sweep | grill, security, council | **Fixed** (bug 27); sweep every 15 min |
| Loop eval circular, ignores the window | hiring read, council | **Fixed** (held-out kinds, pace replay, bug 32) and published where the rule fails |
| No baseline for "0 duplicates" | hiring read | **Built:** `harness.py --naive` |
| No real agent ever went through it | hiring read, council | **Built:** `demo/llm_agent.py` (local Ollama, $0) |
| Property-based test of the escrow protocol | council | **Built:** `tests/test_escrow_properties.py` |
| Cedar value forging, empty closed leases piling up, fail-open account check, no PITR, no alarms, unused IAM action | security, correctness | **Fixed** |
| Refuse runs whose tenant mapping changed; a session nonce so two bridges can't share a run; reserve-then-settle billing | grill, council | **Deferred**, listed as limitations |
| Restrict agent-role trust to named principals; a REST API with a resource policy | security | **Deferred:** depends on who deploys it; REST costs 3.5× per request |
| Embedding or ML loop detector on the request path | council (both, as a warning) | **Rejected:** a network hop, breaks the single transaction, and a model trained on synthetic traces learns the generator |

**Batch review of the round-3 diff (Gemini).** 10 findings, weighed one by one: 8 bugs fixed (34–41), plus the dead `cost == 0` branch in `_grants` deleted. A second Gemini pass over those fixes found 5 more problems, all accepted. The worst was a regression in the first fix for bug 35, a step hole that a restart would re-run. Gemini proposed reclaiming the step only if nothing had taken the next one; that missed the case where another call came in between, so the call stays pinned instead. The last finding, that the HTTP 401/403/404 classification was unsafe, partly reverted one of round 3's own fixes (bug 39). Bug 42 came from reading the deployed audit trail afterwards, not from any reviewer.

**Security audit.** A unit-review security audit ran over the whole repo: 6 read-only reviewers (no shell, no write), a second check of every finding, a cross-unit pass over 30 open items, and a variant search. It used [THREAT-MODEL.md](../THREAT-MODEL.md). All 6 findings were confirmed and none were refuted:

| Finding | Severity | Verdict |
|---|---|---|
| Quadratic regex in the loop breaker | medium | **Fixed** (bug 43) |
| `params` and `_meta` forwarded past Cedar | medium (holds only if a tool reads them) | **Fixed** (bug 44) |
| One stage-wide throttle and no per-agent quota; no reserved concurrency | medium | **Partly fixed** afterwards: a per-agent rate limit inside the claim transaction caps tool calls per agent. The stage throttle stays shared (a per-key front-door quota needs a REST API usage plan), and reserved concurrency doesn't fit a new account's 10-execution limit |
| Other accounts drain the shared throttle before the gateway refuses them | medium | **Deferred** (already an accepted risk): fixing it needs a REST API with a resource policy |
| Tool server forges the gateway marker | low | **Fixed** (bug 45) |
| Forward timeout per socket operation | low | **Fixed** for the body (bug 46) |

The dependency check pinned every package in `requirements-lock.txt` (CI installs from it) and looked up all 43 versions in OSV: no known advisories. The Lambda bundle ships only `cedarpy`, pinned to the same version; boto3 comes from the Lambda runtime. [THREAT-MODEL.md](../THREAT-MODEL.md) records the decisions from this round: what counts as a finding, in priority order, and which report classes are closed as accepted risks.
