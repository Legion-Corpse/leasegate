"""Closed-loop load against a deployed gateway; client-side latency percentiles.

  python bench/load.py --url <ApiUrl> --role-arn <LeaseGateBenchAgentArn> --workers 3 --seconds 120

Each worker sends echo calls back-to-back (new step each time, distinct args, so neither replay nor the
loop breaker is what's measured). Gateway-internal overhead for the same window: bench/insights.py.
"""
import argparse
import json
import statistics
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))

from leasegate.client import SignedClient, session_for  # noqa: E402


def word(n):
    """n -> a, b, ..., z, aa, ab, ... so that distinct traffic has distinct words. The loop breaker's shape
    signature ignores case, punctuation, word order and filler words, and drops retry counters ("attempt 3",
    "try #4") and timestamps (other numbers are kept): calls meant to be distinct should differ in words."""
    s, n = "", n + 1
    while n:
        n, r = divmod(n - 1, 26)
        s = chr(97 + r) + s
    return s


def pct(xs, p):
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(round(p / 100 * (len(xs) - 1))))]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", required=True)
    ap.add_argument("--role-arn", required=True)
    ap.add_argument("--workers", type=int, default=3)
    ap.add_argument("--seconds", type=int, default=120)
    a = ap.parse_args()

    client = SignedClient(a.url)
    client.session = session_for(a.role_arn, client.region)
    run = f"load-{int(time.time())}"
    lat, errors, lock = [], {}, threading.Lock()
    deadline = time.time() + a.seconds

    def worker(w):
        step = 0
        while time.time() < deadline:
            msg = {"jsonrpc": "2.0", "id": step, "method": "tools/call",
                   "params": {"name": "echo", "arguments": {"text": f"{word(w)} {word(step)}"},
                              "_meta": {"leasegate/run": f"{run}-{w}", "leasegate/step": step}}}
            t = time.perf_counter()
            try:
                resp = client.send(msg)
                key = None if "result" in resp else str(resp["error"]["code"])
            except Exception as e:  # SignedClient raises RuntimeError("HTTP <status>: ...") for HTTP errors
                key = str(e).split(":")[0] if isinstance(e, RuntimeError) else type(e).__name__
            ms = (time.perf_counter() - t) * 1000
            with lock:
                if key is None:
                    lat.append(ms)
                else:
                    errors[key] = errors.get(key, 0) + 1
            step += 1
        client.send({"jsonrpc": "2.0", "id": "c", "method": "leasegate/closeRun", "params": {"run": f"{run}-{w}"}})

    threads = [threading.Thread(target=worker, args=(w,)) for w in range(a.workers)]
    t0 = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = time.time() - t0
    out = {"workers": a.workers, "seconds": round(elapsed, 1), "ok": len(lat), "errors": errors,
           "throughput_rps": round(len(lat) / elapsed, 1),
           "client_ms": {"p50": round(pct(lat, 50), 1), "p90": round(pct(lat, 90), 1), "p99": round(pct(lat, 99), 1),
                         "max": round(max(lat), 1), "mean": round(statistics.mean(lat), 1)} if lat else None}
    print(json.dumps(out, indent=2))
    path = ROOT / "bench" / "results" / f"load-{time.strftime('%Y%m%dT%H%M%S')}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(out, indent=2))
    print(f"-> {path.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
