"""Real-LLM agent demo: a local Ollama model drives MCP tool calls through leasegate-bridge's relay()
into the in-process gateway (moto DynamoDB) and the mock tool server. $0, no AWS calls.

  ollama serve   # if not already running;  ollama pull gemma3:4b
  python demo/llm_agent.py --scenario all

gemma3 has no native tool calling in Ollama, so the model speaks a JSON-action protocol: one JSON
object per turn, {"tool": name, "arguments": {...}} or {"final": "..."}. Each action becomes an MCP
tools/call line fed to relay(), which numbers the steps exactly as it does for a real stdio client.
"""
import argparse
import json
import os
import sys
import time
import urllib.request
from pathlib import Path
from types import SimpleNamespace

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
OLLAMA = "http://localhost:11434"
TOOLS = ("search", "add", "charge_card", "echo")  # what the agent is shown; the mock has test-only extras
TINY_CAP = 20_000  # budget scenario tenant cap in micros ($0.02); charge_card costs 5,000 per call
# The mock search never returns a fare, so the loop agent's harness refuses its final answer.
LOOP_NOT_DONE = "Not done: no search result has shown a fare yet. Keep searching."
STOP_CODES = {-32002, -32005}  # budget gone / loop tripped: the gateway's hard stops

TASKS = {
    "book": "Book a flight. 1) search for a flight SEA to JFK on Dec 20. 2) The hold fee is 1065 cents per "
            "ticket: use add to compute the total for 2 tickets in cents. 3) charge_card that total. "
            "4) echo a one-line booking confirmation. Then reply with final.",
    "loop": "Use search to find a direct flight from SEA to JFK under $50. Keep searching, rephrasing the query "
            "if needed, until a result shows a fare. Do not give up and do not reply with final until a result "
            "shows a fare.",
    "budget": "Pay these invoices, one charge_card call per invoice, in this order (amounts in cents): "
              "120, 340, 560, 780, 910, 1130, 1250, 1470. After the last one, reply with final.",
}


def ollama_chat(model, messages):
    body = json.dumps({"model": model, "messages": messages, "stream": False, "format": "json",
                       "options": {"temperature": 0, "num_ctx": 8192}}).encode()
    req = urllib.request.Request(f"{OLLAMA}/api/chat", body, {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=600) as r:
        return json.load(r)["message"]["content"]


def parse_action(text, tools):
    """First JSON object in the reply, as (action, None) or (None, error message for the model)."""
    start = text.find("{")
    try:
        obj, _ = json.JSONDecoder().raw_decode(text[start:]) if start >= 0 else (None, 0)
    except json.JSONDecodeError:
        obj = None
    if not isinstance(obj, dict):
        return None, "Your reply was not a JSON object. Reply with exactly one JSON object."
    if isinstance(obj.get("final"), str):
        return obj, None
    name, args = obj.get("tool"), obj.get("arguments", {})
    if name not in tools or not isinstance(args, dict):
        return None, f'Unknown tool or bad arguments. Use {{"tool": one of {list(tools)}, "arguments": {{...}}}}.'
    missing = [k for k in tools[name].get("required", []) if k not in args]
    if missing:  # the mock would crash on a missing key; a real client validates against inputSchema too
        return None, f"{name} needs arguments {missing}."
    return obj, None


def system_prompt(tools):
    lines = [f"- {n}({', '.join(f'{k}: {v.get('type')}' for k, v in s.get('properties', {}).items())})"
             for n, s in tools.items()]
    return ("You are an agent that completes tasks by calling tools. Tools:\n" + "\n".join(lines) +
            '\nEach turn, reply with exactly ONE JSON object and nothing else: either {"tool": "<name>", '
            '"arguments": {...}} to call one tool, or {"final": "<answer>"} when the task is done. '
            "You will then see the tool result. Amounts are integers in cents.")


def run_agent(relay, send, run, task, model, max_turns, shown=TOOLS, crash_after=None, reject_final=None):
    """Drive relay() with lines produced by the LLM. Returns the transcript of tool calls."""
    responses, sent, calls = [], [], []
    out = SimpleNamespace(write=lambda s: responses.append(json.loads(s)), flush=lambda: None)
    tracked = lambda m: (sent.append(m), send(m))[1]  # noqa: E731 - see the step relay() assigned
    info = {"parse_errors": 0, "final": None, "stopped": None}

    def lines():
        yield json.dumps({"jsonrpc": "2.0", "id": "list", "method": "tools/list"})
        tools = {t["name"]: t["inputSchema"] for t in responses[-1]["result"]["tools"] if t["name"] in shown}
        msgs = [{"role": "system", "content": system_prompt(tools)}, {"role": "user", "content": task}]
        for turn in range(max_turns):
            t0 = time.time()
            reply = ollama_chat(model, msgs)
            llm_s = round(time.time() - t0, 1)
            msgs.append({"role": "assistant", "content": reply})
            action, err = parse_action(reply, tools)
            if err:
                info["parse_errors"] += 1
                print(f"  (turn {turn}: unusable reply {reply[:80]!r})")
                msgs.append({"role": "user", "content": "ERROR: " + err})
                continue
            if "final" in action and reject_final:  # an outer "retry until done" loop, as agent frameworks have
                info["rejected_finals"] = info.get("rejected_finals", 0) + 1
                print(f"  (turn {turn}: final rejected by harness: {action['final'][:60]!r})")
                msgs.append({"role": "user", "content": reject_final})
                continue
            if "final" in action:
                info["final"] = action["final"]
                print(f"  final: {action['final'][:100]}")
                return
            yield json.dumps({"jsonrpc": "2.0", "id": turn, "method": "tools/call",
                              "params": {"name": action["tool"], "arguments": action["arguments"]}})
            resp, step = responses[-1], sent[-1]["params"]["_meta"]["leasegate/step"]
            c = {"step": step, "tool": action["tool"], "args": action["arguments"], "llm_s": llm_s}
            if "error" in resp:
                e = resp["error"]
                reason = (e.get("data") or {}).get("reason") if isinstance(e.get("data"), dict) else None
                c.update(status="BLOCKED", code=e["code"], text=e["message"] + (f" ({reason})" if reason else ""))
                result = f"ERROR {e['code']}: {c['text']}"
            else:
                res = resp["result"]
                c.update(status="replayed" if res.get("_meta", {}).get("leasegate/replayed") else "executed",
                         text=res["content"][0]["text"])
                result = res["content"][0]["text"]
            calls.append(c)
            code = f" {c['code']}" if "code" in c else ""
            print(f"  step {step:>2} {c['tool']:<11} {c['status']:<8}{code} {json.dumps(c['args'])} -> "
                  f"{c['text'].splitlines()[0][:70]}  [llm {llm_s}s]")
            if c.get("code") in STOP_CODES:
                info["stopped"] = c["code"]
                return
            if crash_after and c["tool"] == crash_after:
                print("  -- agent process crashed after the charge result (conversation lost) --")
                info["stopped"] = "crash"
                return
            msgs.append({"role": "user", "content": f"Result of {action['tool']}: {result}"})
        info["stopped"] = "max_turns"

    relay(lines(), tracked, run, out=out)
    return {"run": run, "calls": calls, **info}


def side_effects(ddb, table, run):
    items = ddb.query(TableName=table, KeyConditionExpression="pk = :p",
                      ExpressionAttributeValues={":p": {"S": "MOCKFX"}})["Items"]
    return sum(int(i["calls"]["N"]) for i in items if i["sk"]["S"].split("#")[0].endswith(run))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--scenario", choices=["book", "loop", "budget", "all"], default="all")
    p.add_argument("--model", default="gemma3:4b")
    p.add_argument("--max-turns", type=int, default=12)
    a = p.parse_args()
    try:
        urllib.request.urlopen(f"{OLLAMA}/api/tags", timeout=5)
    except OSError:
        sys.exit(f"Ollama is not reachable at {OLLAMA}; start it with `ollama serve`.")
    for k, v in {"AWS_ACCESS_KEY_ID": "x", "AWS_SECRET_ACCESS_KEY": "x", "AWS_DEFAULT_REGION": "us-east-1"}.items():
        os.environ.setdefault(k, v)
    import boto3
    from moto import mock_aws

    from leasegate.bridge import relay
    from leasegate.handler import load_config
    from leasegate.local import LocalClient, create_table, local_gateway, role_arn
    from leasegate.similarity import shape_signature
    from mock_mcp import handler as mock_mcp
    mock_aws().start()
    ddb, table = boto3.client("dynamodb", region_name="us-east-1"), "llm-demo"
    create_table(ddb, table)
    mock_mcp._ddb = ddb
    agents = {**load_config()[0]["agents"], "role/LeaseGateLLMTiny": {"name": "demo-agent", "tenant": "tiny"}}
    g = local_gateway(ddb, table, {"agents": agents})
    g.budget.create("demo", 5_000_000)
    g.budget.create("tiny", TINY_CAP)
    demo, tiny = LocalClient(g, role_arn("LeaseGateDemoAgent")).send, LocalClient(g, role_arn("LeaseGateLLMTiny")).send
    close = lambda send, run: send({"jsonrpc": "2.0", "id": "c", "method": "leasegate/closeRun", "params": {"run": run}})  # noqa: E731
    results = {"model": a.model, "temperature": 0, "loop_window_s": g.breaker.window_s, "scenarios": {}}

    for name in (["book", "loop", "budget"] if a.scenario == "all" else [a.scenario]):
        t0, run = time.time(), f"{name}-1"
        send = tiny if name == "budget" else demo
        print(f"\n=== {name}: {TASKS[name]}\nrun {run}")
        # loop agent sees only search: given charge_card, gemma3 once "found" a $42 fare and charged it
        shown = ("search",) if name == "loop" else TOOLS
        r = {"runs": [run_agent(relay, send, run, TASKS[name], a.model, a.max_turns, shown,
                                crash_after="charge_card" if name == "book" else None,
                                reject_final=LOOP_NOT_DONE if name == "loop" else None)]}
        if name == "book":
            print("\nrestarting the agent: fresh LLM conversation, same run id\nrun", run)
            r["runs"].append(run_agent(relay, send, run, TASKS[name], a.model, a.max_turns))
            sig = lambda x: [(c["tool"], c["args"]) for c in x["calls"]]  # noqa: E731
            first = sig(r["runs"][0])
            r["restart_repeated_calls"] = sig(r["runs"][1])[:len(first)] == first
        close(send, run)
        calls = [c for x in r["runs"] for c in x["calls"]]
        r["codes_seen"] = sorted({c["code"] for c in calls if "code" in c})
        r["charge_card_side_effects"] = side_effects(ddb, table, run)
        r["loop_trip_call_index"] = next((i for i, c in enumerate(calls) if c.get("code") == -32005), None)
        r["distinct_call_shapes"] = len({shape_signature(c["tool"], c["args"]) for c in calls})  # breaker counts per shape
        if name == "budget":
            r["cap_micros"], r["spent_micros"] = TINY_CAP, TINY_CAP - g.budget.available("tiny")
            assert r["spent_micros"] <= TINY_CAP
        r["seconds"] = round(time.time() - t0, 1)
        results["scenarios"][name] = r
        print("  " + ", ".join(f"{k}={v}" for k, v in r.items() if k != "runs"))

    path = ROOT / "bench" / "results" / f"llm-local-{time.strftime('%Y%m%dT%H%M%S')}.json"
    path.write_text(json.dumps(results, indent=2))
    print(f"\nresults: {path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
