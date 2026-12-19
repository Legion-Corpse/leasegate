# LeaseGate design

The README covers what LeaseGate does and the measured results. This document covers how it works and why. It is written so that every claim points at code or at a test.

- [Request path](#request-path)
- [Escrow-lease spend caps](#escrow-lease-spend-caps)
- [Step journal and crash replay](#step-journal-and-crash-replay)
- [Runs: ownership, closing, reuse](#runs-ownership-closing-reuse)
- [Loop breaker](#loop-breaker)
- [Policy](#policy)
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
    GW->>GW: less than forward + journal time left in this invocation? refund, -32006
    GW->>T: Forward (timeout, no retries, idempotency key)
    alt tool certainly didn't run (throttled, refused, never connected)
        GW->>DB: ONE transaction: delete our STEP + loop window −1 + refund
        GW-->>Ag: -32006 retry the same step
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
    IN_FLIGHT --> UNKNOWN: reclaimer, if still IN_FLIGHT 2 min later (the gateway died mid-call)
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

**Lost responses on the claim itself** can't double-charge. botocore fills in a `ClientRequestToken` for every `TransactWriteItems` call and resends the same token on its own retries, and DynamoDB treats a repeated token as the same transaction (`test_boto_reuses_its_client_request_token_on_retries`).

**The bridge** (`leasegate-bridge`) numbers steps for MCP clients that know nothing about LeaseGate:
- A step number is consumed only when the call settles.
- On a transport error or a `-32006`, the same call is retried on the same step.
- While a step is unresolved (`-32004`, or `-32003` `IN_FLIGHT`/`UNKNOWN`), re-sending the *same* call keeps the step number, so the gateway keeps refusing it. Only a *different* call moves on (bug 12).

---

## Runs: ownership, closing, reuse

- **Owned by tenant and agent.** The first draw writes `tenant` and `agent` onto the lease. Every later debit is conditioned on both, so another agent of the same tenant can't spend from the run, replay its results or close it (`test_another_agent_of_the_same_tenant_cannot_use_the_run`).
- **Closed for good.** `closeRun` returns the lease and sets `closed`, writing an empty closed lease if the run never charged. A closed run still replays its completed steps (a restarted agent can read what happened), but every new charge fails its condition: run ids can't be reused (`test_closed_run_replays_but_never_runs_again`).
- **Abandoned runs.** The reclaimer returns their money but does *not* close them, so a crashed agent can restart the run hours later and still replay it.
- **Known gap:** a run that was never closed, and is restarted after its completed steps' 30-day TTL, would run those steps again. The fix, refusing runs whose lease is older than the retention period, is listed under limitations.

---

## Loop breaker

The breaker counts calls of the same **shape** per run, in fixed 60 s windows, and trips on the 6th. The count is a conditional `ADD` on a `WINDOW#<shape>#<bucket>` item inside the claim transaction. That makes it free in round trips, and a tripped call is never claimed or charged.

**Shape, not exact match.** A stuck LLM agent rarely repeats itself byte for byte. It rephrases, bumps "attempt 3" to "attempt 4", or adds a timestamp. `leasegate.similarity.shape_signature` drops what such an agent varies:
- inside strings, retry counters (`attempt 3`, `try #4`) and timestamps;
- case, punctuation, word order and filler words.

Every other number stays, because IDs, paths, dates, amounts and pages are usually the payload. The choice was made offline (`bench/loops/eval.py`). The test set is 640 synthetic episodes: 7 kinds of stuck agent and 9 kinds of healthy one, threshold k = 5.

| Detector | Recall (stuck runs caught) | False positives (healthy runs tripped) | Counter items per call |
|---|---|---|---|
| Exact match (v1) | 0.286 | 0.000 | 1 |
| Shape v1: every number masked | 0.857 | 0.350 (first, 5-kind test set) | 1 |
| Shape v2: digits masked inside strings | 0.857 | **0.333**: every ID lookup, URL crawl and date sweep | 1 |
| **Shape v3: only retry counters and timestamps dropped (deployed)** | **0.857** | **0.000** | 1 |
| SimHash LSH over trigrams, 4 bands | 0.575 | 0.081 | 4 |
| Trigram cosine vs whole history (upper bound, not deployable in one round trip) | 0.893 | 0.306 | n/a |

**Each version was caught by a better test set.**
- v1's false positives were pagination and batch arithmetic.
- v2 scored 0.000 on the original five healthy kinds. A reviewer pointed out that none of them used string IDs. Adding ID lookups, URL crawls, date sweeps and non-English queries exposed it.
- v3 also scores recall 0.857 / false positives 0.000 on a held-out seed (960 episodes).

What shape still misses is random typos. Only SimHash and the cosine oracle catch those, at the cost of false positives and, for SimHash, four counter writes per call. These traces come from a generator, so the absolute numbers describe that generator. The comparison between detectors is the part that transfers.

**Fixed windows** are the price of doing this inside the transaction: it can't read the count back or reset it. A loop that straddles a window boundary gets up to 10 calls through instead of 5. That's still a hard bound, and the chaos harness checks it.

---

## Policy

Policies are plain Cedar, loaded at cold start. The snippet below is illustrative; the shipped policies are in `src/leasegate/config/policies/default.cedar`.

Cedar skips a policy whose evaluation errors, which for a `forbid` means the request would be **allowed**. LeaseGate therefore denies whenever Cedar reports any error. Floats and nulls, which Cedar can't represent, are passed as strings, so a numeric condition on them errors and denies.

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

---

## Failure handling

| Failure | What happens | Where |
|---|---|---|
| Tool throttled, missing, refused, connection never opened | Refund + `-32006`; the retry runs it | `forward.py` (`UpstreamNotExecuted`) |
| Tool times out or the connection drops mid-request | `UNKNOWN`, `-32004`, refused until resolved | `handler.py` |
| Result over 350 KB | `COMPLETED` with a not-retained marker; replays get `-32007`, never a re-run | `journal.complete` |
| Journal write fails after the tool ran | Agent gets the result; step marked `UNKNOWN` so blind retries are refused | `handler.py` |
| Gateway Lambda would time out mid-call | Checked before forwarding: refund + `-32006` | `handler.py` (`min_remaining_ms`) |
| Gateway Lambda dies anyway | Step stays `IN_FLIGHT`; the reclaimer marks it `UNKNOWN` after 2 min, which puts it in the audit trail | `audit/reclaim.py` |
| Malformed or deeply nested JSON, oversized run id or step, unexpected exception | JSON-RPC error (`-32700`, `-32602`, `-32603`), never an HTTP 500 that clients retry forever | `handler.py` |
| Audit batch keeps failing | Bisected, retried 3×, then sent to an SQS dead-letter queue | `infra/stack.py` |

---

## Data model

One table, `pk` / `sk` string keys, on-demand capacity, Streams `NEW_IMAGE`, TTL on `ttl`.

| pk | sk | Attributes | Notes |
|---|---|---|---|
| `TENANT#<t>` | `BUDGET` | `cap`, `available` | Never expires |
| `RUN#<t>/<run>` | `LEASE` | `tenant`, `agent`, `remaining`, `spent`, `expires_at`, `closed` | Never TTL'd: deleting it would destroy money and allow run-id reuse |
| `RUN#<t>/<run>` | `STEP#<n:06d>` | `state`, `args_hash`, `attempt`, `agent`, `tenant`, `tool`, `cost`, `result`, `error`, `started_at`, `ended_at`, `ttl` | `ttl` (30 days) only once `COMPLETED` |
| `RUN#<t>/<run>` | `WINDOW#<shape>#<bucket>` | `hits`, `ttl` | Loop-breaker count for one fixed window (`bucket = now // 60`); expires two windows later |
| `MOCKFX` | `<t>/<run>#<n:06d>` | `calls` | Mock tool's side-effect counter. One constant partition, so IAM pins the mock with `StringEquals` on `dynamodb:LeadingKeys`: the tool server can't touch budgets or journals |

All of a run's items share a partition, so `leasegate show-run <tenant/run>` is a single `Query`.

**IAM:**
- The gateway gets item-level actions only: `GetItem`, `PutItem`, `UpdateItem`, `DeleteItem`, `ConditionCheckItem`. No `Scan`, no batch writes.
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
6. **The test double lied about concurrency.** Under threads, moto lost 200 µ$ between the budget and the lease. Real DynamoDB is atomic per request; moto isn't thread-safe. **Fix:** `AtomicRequests` serializes each request (the DynamoDB model), so tests exercise interleaving without false failures.
7. **A stale attempt could overwrite a retried step.** After an operator resolved a step and the agent retried it, a slow first attempt finishing late would have written its outcome over the new one. **Fix:** `complete`/`mark_unknown` are conditional on the attempt id. **Test:** `test_stale_attempt_cannot_finish_a_reclaimed_step`.
8. **The bridge renumbered steps after transport errors.** It advanced the step counter on transport errors and retryable responses, so a restarted agent's numbering diverged from the journal. **Fix:** a step number is consumed only when the call settles. **Test:** `test_bridge_keeps_step_number_when_call_did_not_settle`.
9. **A conflict could be misread as a tripped breaker.** With the loop count inside the claim transaction, DynamoDB can cancel with `TransactionConflict` on one item and `ConditionalCheckFailed` on another in the same response. **Fix:** retryable codes are checked before any condition. **Test:** `test_conflict_next_to_a_failed_precondition_is_retried`.
10. **Throttled tool calls counted as loop repeats.** A call refunded because the tool never ran still counted in its loop window. **Fix:** the refund transaction also decrements the window. **Test:** `test_refunded_calls_do_not_count_towards_the_loop_breaker`.
11. **A tight timeout under load turned into `UNKNOWN` steps.** In the first chaos run, 16 contending threads made the mock exceed a 0.5 s forward timeout. The gateway behaved correctly: no duplicates, blind retries refused. But it showed the forward timeout must sit well above the tool's p99 under load.
12. **The bridge turned a retry of an `UNKNOWN` call into a new step, charging the card twice.** It treated `-32004` and `-32003` as settled. A lost response made step 0 `UNKNOWN`, the MCP client retried, and the retry went out as step 1, which ran. **Fix:** while a step is unresolved, the same call keeps its step number; only a different call moves on. **Test:** `test_bridge_never_turns_a_retry_of_an_unknown_call_into_a_new_step`.
13. **A Lambda timeout after the claim left a charged step `IN_FLIGHT` forever, invisible.** The DynamoDB retries plus the forward timeout could exceed the 10 s function timeout. **Fix:** refuse to forward without enough time left (refund + `-32006`), and have the reclaimer mark steps still `IN_FLIGHT` after 2 minutes as `UNKNOWN`. **Tests:** `test_too_little_lambda_time_left_refunds_instead_of_risking_a_stuck_step`, `test_reclaimer_surfaces_steps_a_dead_gateway_left_in_flight`.
14. **TTL let ambiguous steps expire into a re-run.** Every claim carried the 30-day TTL, so an `UNKNOWN` step quietly disappeared and the next retry ran the tool. **Fix:** TTL is set only when a step completes. **Test:** `test_unfinished_steps_conflict_until_resolved`.
15. **Money stranded in a run's own lease.** The fallback draw asked the tenant for the whole cost, ignoring what the lease already held. A tenant with $0.09 left could be refused a $0.06 call. **Fix:** draw only the shortfall, conditioned on the lease balance. **Test:** `test_shortfall_draw_uses_money_already_in_the_lease`.
16. **Runs weren't bound to an agent, and closing didn't close.** Another agent of the same tenant could replay a run's results, spend from it or close it. Calls after `closeRun` reopened the lease. **Fix:** the lease records its agent and a `closed` flag, both checked inside the charge condition. **Tests:** `test_run_is_bound_to_its_agent`, `test_closed_run_never_spends_again`.
17. **Bad input became an HTTP 500, which the bridge retried forever.** Examples: a 3,000-character run id (DynamoDB key limit) or deeply nested JSON (`RecursionError`). **Fix:** bounded run id and step, and a catch-all that returns JSON-RPC errors. **Tests:** `test_oversized_run_or_step_is_invalid_params`, `test_unexpected_errors_and_deep_json_are_jsonrpc_errors_not_500s`.
18. **"Never sent" was recorded as "maybe ran".** An unsupported target or a connection that never opened marked the step `UNKNOWN` and kept the charge. **Fix:** classify them as not executed: refund and retry. **Test:** `test_unsupported_or_unreachable_target_is_not_executed`.
19. **Audit rows near midnight landed in the wrong day.** A batch was filed under its first row's date. **Fix:** group rows by their own day. **Test:** `test_audit_rows_go_to_their_own_day`.

---

## Design decisions

| Decision | Alternative | Why |
|---|---|---|
| Escrow leases | Sharded counters, Redis `DECRBY` | Sharding breaks the hard cap. Redis means always-on cost, a VPC and NAT |
| Claim + debit in one transaction | Separate journal write and charge | Never a step without payment or payment without a step |
| Loop count inside that transaction, fixed windows | Separate sliding-window write | One fewer round trip (p99 58 → 31 ms) and tripped calls are never charged; costs a looser bound at window edges |
| Shape signature for loops | Exact match; SimHash; embeddings | Tripled recall at zero extra cost and 0 false positives on 640 labelled runs; embeddings would put a network call on the hot path |
| `UNKNOWN` state + operator `resolve` | "Exactly-once" claims | Honest about the Two Generals problem; ambiguity goes to a person with the facts |
| Deny on any Cedar error | Trust `allowed` | Cedar skips erroring policies, which turns a broken `forbid` into an allow |
| Cedar in-process | Amazon Verified Permissions | Same language, no per-request fee, no network hop on the hot path |
| SigV4 / IAM identity | Cognito JWT, API keys | Agents on AWS already have roles; nothing to manage or leak |
| Tenant-scoped keys, agent-bound runs | Global run ids | Agents choose run ids, so they can't be trusted to be unique or private |
| Bridge-side fencing of unresolved steps | A server-side fence item per call hash | Same safety for MCP clients without an extra transactional write on every call |
| 30-day TTL on completed steps + periodic scan | Sparse GSI on open leases | Simpler at portfolio scale. The upgrade path is a `KEYS_ONLY` sparse GSI on an `open` flag, set at the first draw and removed on release, so fast-path charges cause no GSI writes |
| JSON-RPC errors over HTTP 200 | HTTP 4xx/5xx | MCP clients parse JSON-RPC errors; an HTTP error surfaces as a transport failure |
| Mock tool for tests and benchmarks | Real LLM in the loop | Deterministic, repeatable and free |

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
