# Threat model: LeaseGate
<!-- threat-model-format: 1 -->

## System
LeaseGate is a serverless MCP gateway on AWS: API Gateway HTTP API (IAM/SigV4 auth) → a Python Lambda that enforces
Cedar policy, escrow-lease spend caps, an idempotent step journal and a loop breaker → MCP tool servers (Lambda or HTTPS).
State is one DynamoDB table; a Streams consumer writes an S3/Athena audit trail; a scheduled reclaimer frees abandoned
leases. Operators use the `leasegate` CLI; MCP clients use `leasegate-bridge` (stdio → SigV4). One account and region per
deployment, operated by the account owner (assumed). `infra/` is the deployment; it ships `src/mock_mcp/` as the only
tool server (a demo double with mock side effects). `tests/`, `bench/` and `demo/` do not ship.

## Principals
- P1 Other AWS account: any SigV4 signer outside the deployment account. Controls: the whole HTTP request. Trusted for: nothing.
- P2 Agent: an IAM role in the account mapped to (agent name, tenant) in `gateway.json`; in practice driven by an LLM, so
  its inputs are attacker-influenced (prompt injection). Controls: JSON-RPC body: method, tool name, arguments, `_meta`
  run id and step, retry timing and concurrency. Trusted for: its identity via SigV4 only; calling the tools its Cedar
  policy permits, within its tenant's budget.
- P3 Tool server: an upstream MCP server. Controls: its responses, their size, timing and status codes. Trusted for: doing
  the work asked; not for reaching gateway state (assumed: tool servers may be third-party).
- P4 Operator: a person with table access running the CLI. Controls: budgets, `resolve`, result files. Trusted for:
  budget and journal administration; not for racing other operators safely without the CLI's conditions.
- P5 Account principal allowed `sts:AssumeRole` on agent roles (agent roles trust the account root). Trusted as the
  agent it assumes (assumed: accepted risk, documented in the README).

## Assets
- A1 Tenant spend cap: money an agent can make tools spend; overspend or another tenant's budget is the main loss.
- A2 Side effects of tools (charges, writes): running one twice, or running one that policy denies.
- A3 Journal contents: stored tool results of a run, readable through replay.
- A4 Audit trail in S3: the record of what was charged and refunded.
- A5 AWS bill of the deployment owner: requests, invocations, writes, logs.

## Wanted
- W1 A call executes, or is charged, without passing Cedar policy for that agent, tool and arguments. Where: S1, S2. Why: the core control. (assumed)
- W2 Spending past a tenant's cap, or from another tenant's budget or another agent's run. Where: S2, S3. Why: A1. (assumed)
- W3 A tool side effect runs twice for one (run, step), or a replay returns another tenant's or agent's result. Where: S2, S4, S5. Why: A2, A3. (assumed)
- W4 A caller outside the configured account, or an unmapped role, gets any tool call through. Where: S1. Why: P1 is untrusted. (assumed)
- W5 A tool server's response reaches or corrupts gateway state, budgets, or other tenants' data. Where: S2, S6. Why: P3 is untrusted. (assumed)
- W6 Audit rows that misstate what was charged or refunded. Where: S6. Why: A4. (assumed)
- W7 One request that costs the owner disproportionate money or stops the gateway for other agents. Where: S1, S2. Why: A5. (assumed)

## Not wanted
(none stated by the owners yet)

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
  - I1 Only an assumed-role ARN in `EXPECTED_ACCOUNT_ID` whose role is in `cfg["agents"]` is an agent; others get -32001. Enforced: `src/leasegate/handler.py` `agent_key`, `Gateway.handle`.
  - I2 Only `tools/call`, `initialize`, `ping`, `tools/list`, the two notifications and `leasegate/closeRun` are served. Enforced: `src/leasegate/handler.py` `PASSTHROUGH`, `Gateway.handle`.
  - I3 Every body that fails to parse, and every unexpected exception, returns HTTP 200 with a JSON-RPC error and charges nothing. Enforced: `src/leasegate/handler.py` `handler`, `_reject_constant`.
  - I4 Upstream error text is logged, never returned to the client. Enforced: `src/leasegate/handler.py` `_tools_call` `refuse`.
- sinks: config lookup by role name, logs

### S2 Tool call path (policy, claim, forward)
- paths: `src/leasegate/handler.py`, `src/leasegate/policy.py`, `src/leasegate/similarity.py`, `src/leasegate/forward.py`, `src/leasegate/config/**`
- reached by: P2
- input: tool name, arguments, `_meta` run id and step
- invariants:
  - I5 Cedar is evaluated before replay or claim, and any diagnostic error denies. Enforced: `src/leasegate/policy.py` `Policy.authorize`.
  - I6 Agent arguments cannot become Cedar entities or extensions (`__` keys refused). Enforced: `src/leasegate/policy.py` `cedar_value`.
  - I7 Journal keys are `RUN#<tenant>/<run>`; tenants may not contain `/`. Enforced: `src/leasegate/handler.py` `scoped_run`, `load_config`.
  - I8 Run id ≤ 256 chars and step an int in 0..999999. Enforced: `src/leasegate/handler.py` `_tools_call`.
  - I9 The forwarder follows no redirects, caps response size and body read time, and only targets `lambda:` or `https://`. Enforced: `src/leasegate/forward.py` `_NoRedirect`, `Forwarder.send`, `_post`.
  - I19 Upstream gets only `name`, `arguments`, `progressToken` and the gateway's idempotency key; tool errors lose the gateway marker. Enforced: `src/leasegate/handler.py` `FORWARDED_META`, `_strip_marker`.
  - I20 Requests over 1 MB are refused before parsing. Enforced: `src/leasegate/handler.py` `handler` (`MAX_REQUEST_BYTES`).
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
- sinks: STEP and WINDOW items, replayed results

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
  - I18 The reclaimer releases only expired, open leases and never closes a run. Enforced: `src/audit/reclaim.py` `reclaim`, `src/leasegate/budget.py` `Budget.release` (`only_expired`).
- sinks: S3 objects, lease releases, step state changes

## Global invariants
- G1 The gateway role has item-level DynamoDB actions only (no Scan, no batch). Enforced: `infra/stack.py` `table.grant(gateway, ...)`.
- G2 The tool server role can write only `MOCKFX` items. Enforced: `infra/stack.py` (`dynamodb:LeadingKeys`).
- G3 Tenant spend is always charged before a tool runs and refunded only when the tool certainly did not run. Enforced: `src/leasegate/handler.py` `_tools_call`, `src/leasegate/forward.py` `UpstreamNotExecuted`.
