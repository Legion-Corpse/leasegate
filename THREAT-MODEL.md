# Threat model: LeaseGate
<!-- threat-model-format: 1 -->

## System
LeaseGate is a serverless MCP gateway on AWS: API Gateway HTTP API (IAM/SigV4 auth) → a Python Lambda that enforces
Cedar policy, escrow-lease spend caps, an idempotent step journal and a loop breaker → MCP tool servers (Lambda or HTTPS).
State is one DynamoDB table; a Streams consumer writes an S3/Athena audit trail; a scheduled reclaimer frees abandoned
leases. Operators use the `leasegate` CLI; MCP clients use `leasegate-bridge` (stdio → SigV4). One account and region per
deployment, operated by the account owner. `infra/` is the deployment; it ships `src/mock_mcp/` as the only
tool server (a demo double with mock side effects). `tests/`, `bench/` and `demo/` do not ship.

## Principals
- P1 Other AWS account: any SigV4 signer outside the deployment account. Controls: the whole HTTP request. Trusted for: nothing.
- P2 Agent: an IAM role in the account mapped to (agent name, tenant) in `gateway.json`; in practice driven by an LLM, so
  its inputs are attacker-influenced (prompt injection). Controls: JSON-RPC body: method, tool name, arguments, `_meta`
  run id and step, retry timing and concurrency. Trusted for: its identity via SigV4 only; calling the tools its Cedar
  policy permits, within its tenant's budget.
- P3 Tool server: an upstream MCP server (may be third-party). Controls: its responses, their size, timing and status codes.
  Trusted for: doing the work asked; not for reaching gateway state or forging gateway markers.
- P4 Operator: a person with table access running the CLI. Controls: budgets, `resolve`, result files. Trusted for:
  budget and journal administration; not for racing other operators safely without the CLI's conditions.
- P5 Account principal allowed `sts:AssumeRole` on agent roles (agent roles trust the account root). Trusted as the
  agent it assumes (accepted risk; see N3).

## Assets
- A1 Tenant spend cap: money an agent can make tools spend; overspend or another tenant's budget is the main loss.
- A2 Side effects of tools (charges, writes): running one twice, or running one that policy denies.
- A3 Journal contents: stored tool results of a run, readable through replay.
- A4 Audit trail in S3: the record of what was charged and refunded.
- A5 AWS bill of the deployment owner: requests, invocations, writes, logs.

## Wanted
- W4 A caller outside the configured account, or an unmapped IAM principal, gets any MCP request through. Where: S1. Why: P1 is untrusted.
- W1 A call executes, replays, or is charged without passing Cedar policy for that agent, tool and arguments, or a disallowed MCP method reaches a tool server. Where: S1, S2. Why: the core control (A2, A3).
- W2 Spending past a tenant's cap, or from another tenant's budget or another agent's run. Where: S2, S3. Why: A1.
- W3 A tool side effect runs twice for one (run, step), or a replay returns another tenant's or agent's result. Where: S2, S4, S5. Why: A2, A3.
- W5 A tool server's response reaches or corrupts gateway state, budgets, bridge fencing, or other tenants' data. Where: S2, S5, S6. Why: P3 may be third-party.
- W7 A single request, or low-volume crafted input, that causes disproportionate AWS cost, a CPU hang, or timeout amplification before spend caps apply. Where: S1, S2. Why: A5.
- W6 Audit rows that misstate what was charged or refunded. Where: S6. Why: A4.

## Not wanted
- N1 Sustained-traffic DoS or shared-throttle exhaustion (the per-agent rate limit counts only tool calls that reach the claim; no reserved concurrency).
  Reason: a per-key front-door quota needs a REST API usage plan, and reserved concurrency does not fit a new account's 10-execution limit; a call that gets past the per-agent limit (I21) stays in scope; single-request amplification stays in scope under W7. Source: README `Known limitations`; DESIGN `Threat model`, `Review log` (Security audit).
- N2 Cross-account request cost or throttle drain before the gateway refuses the caller.
  Reason: an HTTP API has no resource policy, so other accounts are refused in the Lambda (`EXPECTED_ACCOUNT_ID`) after one request and one invocation; a REST API costs 3.5x per request. Source: README `Known limitations`; DESIGN `Threat model`, `Review log` (Third round, Security audit).
- N3 Same-account principals assuming agent roles (`sts:AssumeRole`).
  Reason: agent roles trust the account root in this reference deployment; narrowing trust to named principals is the deployer's choice. Source: README `Known limitations`; DESIGN `Threat model`.
- N4 Attacks that need the operator's own table or AWS access (P4), or a misconfigured `gateway.json` or `policies/*.cedar`.
  Reason: the account owner operates the deployment and is trusted for administration and config; operator-vs-operator races stay in scope under I15. Source: DESIGN `Threat model`, `Policy`.
- N5 Demo behaviour or missing input validation inside `src/mock_mcp/`.
  Reason: a deterministic demo double with deliberate fault tools and mock side effects; escaping its `MOCKFX`-only role (G2) or breaking the gateway's handling of tool responses (W5) stays in scope. Source: README `Repository layout`.
- N6 Findings in non-shipping code: `tests/`, `bench/`, `demo/`.
  Reason: local test, benchmark and demo harnesses that `infra/` does not deploy. Source: README `Repository layout`.
- N7 Evading the loop breaker by varying meaningful arguments, opening fresh runs, or straddling a 600 s window boundary (up to 2x the limit).
  Reason: the breaker is a cheap per-run first line against near-literal repetition; the tenant spend cap is the backstop. Source: README `Loop detection: what works and what doesn't`, `Known limitations`; DESIGN `Loop breaker`.
- N8 Audit storage that is not tamper-evident (no S3 Object Lock or hash chain), and policy refusals kept only in 7-day logs.
  Reason: documented scope trade-off for this deployment. Source: README `Known limitations`.
- N9 Documented deferred edge cases: HTTPS slow-header trickling, restarting a never-closed run after the 30-day step TTL, two bridges on one run id, estimated rather than metered tool pricing, the reclaimer's table scan.
  Reason: accepted or deferred trade-offs at this scale. Source: README `Known limitations`; DESIGN `Bugs caught` (46), `Design decisions`.

## Validation
- V1 A finding names the principal, the request or input it sends, and the code path from `handler.handler` (or the CLI, bridge or stream entry) to the effect.
- V2 Money and replay findings state the DynamoDB items and conditions involved and why the transaction commits.
- V3 Tests: `./.venv/Scripts/python.exe -m pytest` (moto, no AWS); chaos: `python bench/chaos/harness.py --local`.

## Surfaces
### S1 HTTP entry and identity
- paths: `src/leasegate/handler.py`, `infra/stack.py`
- reached by: P1, P2, P5
- input: HTTP body (possibly base64), API Gateway request context with the SigV4 caller ARN
- invariants:
  - I1 Only an IAM caller in `EXPECTED_ACCOUNT_ID` whose `agent_key` (`role/<name>` for assumed roles, else the ARN resource) is in `cfg["agents"]` is an agent; unmapped callers get -32001 and a request without IAM context gets HTTP 403. Enforced: `src/leasegate/handler.py` `agent_key`, `Gateway.handle`, `handler`.
  - I2 Only `tools/call`, `initialize`, `ping`, `tools/list`, the two notifications (without `id`) and `leasegate/closeRun` are served. Enforced: `src/leasegate/handler.py` `PASSTHROUGH`, `NOTIFICATIONS`, `Gateway.handle`.
  - I3 Every body that fails to parse, and every unexpected exception, returns HTTP 200 with a JSON-RPC error. Parse failures and exceptions before the claim charge nothing; an exception after the claim leaves the step `IN_FLIGHT` (charged, since the tool may have run) until the reclaimer marks it `UNKNOWN`. Enforced: `src/leasegate/handler.py` `handler`, `_reject_constant`; `src/audit/reclaim.py` `_mark_stale`.
  - I4 Transport error text is logged, never returned; a tool's own JSON-RPC `error` object is its recorded outcome and is returned minus the gateway marker. Enforced: `src/leasegate/handler.py` `_tools_call` `refuse`, `handler` (`except UpstreamError`), `_strip_marker`.
- sinks: config lookup by `agent_key`, logs

### S2 Tool call path (policy, claim, forward)
- paths: `src/leasegate/handler.py`, `src/leasegate/policy.py`, `src/leasegate/similarity.py`, `src/leasegate/forward.py`, `src/leasegate/config/**`
- reached by: P2, P3 (responses), P5 (as an agent)
- input: tool name, arguments, `_meta` run id and step
- invariants:
  - I5 Cedar is evaluated before replay or claim, and any diagnostic error denies. Enforced: `src/leasegate/policy.py` `Policy.authorize`.
  - I6 Agent arguments cannot become Cedar entities or extensions (`__` keys refused). Enforced: `src/leasegate/policy.py` `cedar_value`.
  - I7 Journal keys are `RUN#<tenant>/<run>`; tenants may not contain `/`. Enforced: `src/leasegate/handler.py` `scoped_run`, `load_config`.
  - I8 Run id ≤ 256 chars and step an int in 0..999999. Enforced: `src/leasegate/handler.py` `_tools_call`.
  - I9 The forwarder follows no redirects and targets only `lambda:` or `https://`. On HTTPS it caps the response at 1 MB and bounds the total body read time (headers only per socket operation); Lambda invokes rely on the AWS payload limit and botocore's read timeout. Enforced: `src/leasegate/forward.py` `_NoRedirect`, `Forwarder.send`, `_post`.
  - I19 On `tools/call`, upstream gets only `name`, `arguments`, `progressToken` and the gateway's idempotency key, and tool errors lose the gateway marker. Pass-through methods carry no tool execution and are forwarded as they are. Enforced: `src/leasegate/handler.py` `FORWARDED_META`, `_strip_marker`.
  - I20 Bodies over `MAX_REQUEST_BYTES` (1,000,000 characters, or the base64 equivalent) are refused before parsing. Enforced: `src/leasegate/handler.py` `handler`.
- sinks: tool invocation, DynamoDB writes, Cedar evaluation

### S3 Escrow budget
- paths: `src/leasegate/budget.py`
- reached by: P2 (through S2), P4
- input: cost from config, run id, tenant and agent from the identity
- invariants:
  - I10 cap = available + Σ lease.remaining + Σ lease.spent; every debit is a conditional TransactWriteItems. Enforced: `src/leasegate/budget.py` `Budget.charge`, `refund`, `release`.
  - I11 A run is bound to the tenant and agent that opened it and never spends after `closed`. Enforced: `src/leasegate/budget.py` `Budget.charge` (lease conditions).
- sinks: tenant BUDGET item, run LEASE items

### S4 Step journal and replay
- paths: `src/leasegate/journal.py`, `src/leasegate/breaker.py`
- reached by: P2 (through S2), P4 (through S5)
- input: args hash, attempt id, outcomes from tool servers
- invariants:
  - I12 A step is claimed with `attribute_not_exists(pk)` in the same transaction as its debit. Enforced: `src/leasegate/journal.py` `Journal.claim_put`, `src/leasegate/handler.py` `Gateway._claim`.
  - I13 Only the claiming attempt can finish a step. Enforced: `src/leasegate/journal.py` `Journal._finish`.
  - I14 Replay requires the same args hash and the same agent. Enforced: `src/leasegate/journal.py` `Journal.outcome_of`, `src/leasegate/handler.py` `Gateway._claim`.
  - I21 An agent's claimed tool calls per rate window never exceed its `max_calls` (shard limits sum to it; refunds take a count back). Enforced: `src/leasegate/breaker.py` `Breaker.rate_update`, `src/leasegate/handler.py` `Gateway._claim`.
- sinks: STEP, WINDOW and RATE items, replayed results

### S5 Operator CLI and bridge
- paths: `src/leasegate/cli.py`, `src/leasegate/bridge.py`, `src/leasegate/client.py`
- reached by: P4 (CLI), P2 and P3 responses (bridge)
- input: CLI arguments and result files; gateway responses to the bridge
- invariants:
  - I15 `resolve` applies only to the attempt it read, and refuses young IN_FLIGHT steps without `--force`. Enforced: `src/leasegate/cli.py` `resolve`, `src/leasegate/journal.py` `_UNSETTLED`.
  - I16 The bridge never sends a call whose outcome is unknown to a fresh step. Enforced: `src/leasegate/bridge.py` `relay`, `_held`.
- sinks: journal writes, budget refunds, MCP client stdout

### S6 Background jobs and audit
- paths: `src/audit/**`
- reached by: P2 indirectly (step contents), P3 indirectly (results and errors in step items)
- input: DynamoDB stream records; table scan
- invariants:
  - I17 Audit rows come only from STEP items: COMPLETED/UNKNOWN new images and REFUNDED deletions of IN_FLIGHT/UNKNOWN. Enforced: `src/audit/writer.py` `handler`.
  - I18 The reclaimer releases only expired leases with money left (including closed leases that got a refund after closing), never closes a run, and marks `IN_FLIGHT` steps older than 120 s `UNKNOWN`, bound to their attempt. Enforced: `src/audit/reclaim.py` `reclaim`, `_mark_stale`; `src/leasegate/budget.py` `Budget.release` (`only_expired`).
- sinks: S3 objects, lease releases, step state changes

## Global invariants
- G1 The gateway role has item-level DynamoDB actions only (no Scan, no batch). Enforced: `infra/stack.py` `table.grant(gateway, ...)`.
- G2 The shipped tool server's role (`MockMcp`) can only `UpdateItem` on `MOCKFX` items; third-party HTTPS tool servers get no AWS access. Enforced: `infra/stack.py` (`dynamodb:LeadingKeys`).
- G3 Tenant spend is always charged before a tool runs and refunded only when the tool certainly did not run. Enforced: `src/leasegate/handler.py` `_tools_call`, `src/leasegate/forward.py` `UpstreamNotExecuted`.
