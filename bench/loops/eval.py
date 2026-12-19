"""Which loop detector should the gateway run? Offline evaluation on labelled synthetic agent traces.

  python bench/loops/eval.py            # writes bench/results/loops-<ts>.json and prints the table

Each episode is one run's sequence of tool calls, labelled stuck (a loop) or healthy. A detector sees calls
one at a time, as the gateway does, and either trips or lets the call through. Reported per detector and
threshold: recall on stuck episodes, false-positive rate on healthy ones, median calls until it trips, and
the extra DynamoDB counter items each call would need (each is 2 WRU inside the claim transaction).

The traces are synthetic, so treat absolute numbers as a property of this generator. What transfers is the
comparison: which kinds of loop each detector misses, and what it costs in false positives.
"""
import json
import random
import statistics
import sys
import time
from collections import Counter, defaultdict
from math import sqrt
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "src"))

import hashlib  # noqa: E402

from leasegate.similarity import _canon, exact_signature, shape_signature  # noqa: E402

CITIES = ["SEA", "JFK", "SFO", "LAX", "ORD", "BOS", "DEL", "BOM", "LHR", "CDG", "NRT", "SYD", "DXB", "SIN"]
TOPICS = ["flights", "hotels", "trains", "car rental", "weather", "visa rules", "restaurants", "museums"]


def _query(r):
    a, b = r.sample(CITIES, 2)
    return f"{r.choice(TOPICS)} {a} to {b} on Dec {r.randint(1, 28)}"


def _noise(r, text):
    """A stuck LLM rephrasing the same request: reorder, filler, case, punctuation."""
    words = text.split()
    if r.random() < 0.6:
        r.shuffle(words)
    if r.random() < 0.5:
        words.insert(r.randrange(len(words) + 1), r.choice(["please", "again", "now", "just"]))
    s = " ".join(words)
    s = s.upper() if r.random() < 0.15 else s.capitalize() if r.random() < 0.3 else s
    return s + r.choice(["", "", ".", "?", "!"])


def _typo(r, text):
    i = r.randrange(len(text))
    return text[:i] + r.choice("abcdefghijklmnopqrstuvwxyz") + text[i + 1:]


# --- stuck agents (label 1) ---

def stuck_exact(r):
    q = _query(r)
    return [("search", {"q": q})] * r.randint(10, 20)


def stuck_counter(r):
    q = _query(r)
    return [("search", {"q": f"{q} (attempt {i + 1})"}) for i in range(r.randint(10, 20))]


def stuck_rephrase(r):
    q = _query(r)
    return [("search", {"q": _noise(r, q)}) for _ in range(r.randint(10, 20))]


def stuck_typo(r):
    q = _query(r)
    return [("search", {"q": _typo(r, q)}) for _ in range(r.randint(10, 20))]


def stuck_timestamp(r):
    amount = r.randint(100, 5000)
    return [("charge_card", {"amount_cents": amount, "request_ts": f"2026-12-19T10:{i // 60:02d}:{i % 60:02d}Z"})
            for i in range(r.randint(10, 20))]


def stuck_cycle(r):
    a, b = ("search", {"q": _query(r)}), ("echo", {"text": "checking results"})
    return [a, b] * r.randint(6, 10)


def stuck_after_work(r):
    """Does useful work first, then gets stuck."""
    return healthy_workflow(r)[:4] + stuck_rephrase(r)


# Held out: written after the deployed rule was frozen, to show where it fails rather than to tune it.

def stuck_nonce(r):
    """Stamps every retry with a fresh request id (digits the shape rule keeps)."""
    q = _query(r)
    return [("search", {"q": q, "request_id": str(r.randint(10 ** 9, 10 ** 10))}) for _ in range(r.randint(10, 20))]


SYNONYMS = {"find": ["find", "look up", "search for", "get me", "show"], "cheap": ["cheap", "budget", "low-cost", "affordable"]}


def stuck_synonym(r):
    """Rephrases with different words each time, not just a different order."""
    a, b = r.sample(CITIES, 2)
    return [("search", {"q": f"{r.choice(SYNONYMS['find'])} {r.choice(SYNONYMS['cheap'])} flights {a} {b}"})
            for _ in range(r.randint(10, 20))]


# --- healthy agents (label 0) ---

def healthy_research(r):
    return [("search", {"q": _query(r)}) for _ in range(r.randint(8, 20))]


def healthy_pagination(r):
    q = _query(r)
    return [("search", {"q": q, "page": p}) for p in range(1, r.randint(3, 12) + 1)]


def healthy_polling(r):
    job = f"job-{r.randint(1000, 9999)}"
    return [("echo", {"text": f"status {job}"})] * r.randint(2, 4)


def healthy_workflow(r):
    out = []
    for _ in range(r.randint(2, 5)):
        q = _query(r)
        out += [("search", {"q": q}), ("add", {"a": r.randint(1, 900), "b": r.randint(1, 900)}),
                ("charge_card", {"amount_cents": r.randint(100, 5000)}), ("echo", {"text": f"booked {q}"})]
    return out


def healthy_id_lookup(r):
    return [("echo", {"text": f"ORD-{r.randint(1000, 9999)}"}) for _ in range(r.randint(6, 15))]


def healthy_url_crawl(r):
    base = r.choice(["users", "orders", "invoices", "repos"])
    return [("search", {"q": f"https://api.example.com/{base}/{i}"}) for i in range(1, r.randint(6, 15) + 1)]


def healthy_date_sweep(r):
    a, b = r.sample(CITIES, 2)
    return [("search", {"q": f"flights {a} to {b} on Dec {d}"}) for d in r.sample(range(1, 29), r.randint(6, 12))]


def healthy_multilingual(r):
    qs = ["vuelos baratos a Madrid", "hôtel près de la gare", "東京 ホテル 安い", "दिल्ली मौसम", "Berlin Museen öffnungszeiten",
          "pizza napoletana Roma", "Zürich Bahnhof Fahrplan", "café à Lyon", "서울 맛집", "إسطنبول فنادق"]
    return [("search", {"q": q}) for q in r.sample(qs, r.randint(6, 10))]


def healthy_daily_report(r):
    """One report per day: ISO dates differ, times are all midnight."""
    return [("search", {"q": "daily sales report", "start": f"2026-12-{d:02d}T00:00:00Z"}) for d in range(1, r.randint(6, 15))]


def healthy_health_checks(r):
    return [("search", {"q": f"http://10.0.0.{i}:8080/health"}) for i in range(1, r.randint(6, 15))]


def healthy_batch_math(r):
    return [("add", {"a": r.randint(1, 10_000), "b": r.randint(1, 10_000)}) for _ in range(r.randint(8, 25))]


STUCK = [stuck_exact, stuck_counter, stuck_rephrase, stuck_typo, stuck_timestamp, stuck_cycle, stuck_after_work]
HELD_OUT_STUCK = [stuck_nonce, stuck_synonym]
HEALTHY = [healthy_research, healthy_pagination, healthy_polling, healthy_workflow, healthy_batch_math,
           healthy_id_lookup, healthy_url_crawl, healthy_date_sweep, healthy_multilingual,
           healthy_daily_report, healthy_health_checks]


def episodes(n_per_kind=40, seed=7, stuck=None):
    r = random.Random(seed)
    eps = []
    for kinds, label in ((stuck or STUCK, 1), (HEALTHY, 0)):
        for kind in kinds:
            eps += [(kind.__name__, label, kind(r)) for _ in range(n_per_kind)]
    return eps


# --- detectors: see calls one at a time; return the 1-based call index where they trip, or None ---

def counting(signatures):
    """Trip when any signature of a call has been seen more than k times in the run."""
    def detector(trace, k):
        seen = Counter()
        for i, (tool, args) in enumerate(trace, 1):
            sigs = signatures(tool, args)
            for s in sigs:
                seen[s] += 1
            if any(seen[s] > k for s in sigs):
                return i
        return None
    return detector


def trigrams(tool, args):
    s = f"{tool} {_canon(args).lower()}"
    return [s[i:i + 3] for i in range(len(s) - 2)]


def simhash(tool, args, bits=64):
    acc = [0] * bits
    for g in trigrams(tool, args):
        h = int.from_bytes(hashlib.blake2b(g.encode(), digest_size=8).digest(), "big")
        for i in range(bits):
            acc[i] += 1 if h >> i & 1 else -1
    return sum(1 << i for i in range(bits) if acc[i] > 0)


def _bands(tool, args, n=4):
    h = simhash(tool, args)
    width = 64 // n
    return [f"{tool}:{b}:{(h >> (b * width)) & ((1 << width) - 1)}" for b in range(n)]


def _cos(a, b):
    dot = sum(v * b.get(g, 0) for g, v in a.items())
    return dot / (sqrt(sum(v * v for v in a.values())) * sqrt(sum(v * v for v in b.values())) or 1)


def oracle_cosine(trace, k, tau=0.8):
    """Upper bound, not deployable in one round trip: compares each call with the run's whole history."""
    hist = []
    for i, (tool, args) in enumerate(trace, 1):
        v = Counter(trigrams(tool, args))
        if sum(_cos(v, h) >= tau for h in hist) >= k:
            return i
        hist.append(v)
    return None


DETECTORS = {
    "exact (deployed v1)": (counting(lambda t, a: [exact_signature(t, a)]), 1),
    "shape": (counting(lambda t, a: [shape_signature(t, a)]), 1),
    "exact + shape": (counting(lambda t, a: [exact_signature(t, a), "s" + shape_signature(t, a)]), 2),
    "simhash LSH (4 bands)": (counting(_bands), 4),
    "oracle cosine (upper bound)": (oracle_cosine, None),
}


def evaluate(eps, thresholds=range(3, 13)):
    rows = []
    for name, (detect, counters) in DETECTORS.items():
        for k in thresholds:
            hits = {lbl: [] for lbl in (0, 1)}
            by_kind = defaultdict(list)
            for kind, label, trace in eps:
                at = detect(trace, k)
                hits[label].append(at)
                by_kind[kind].append(at is not None)
            caught = [a for a in hits[1] if a is not None]
            rows.append({
                "detector": name, "k": k, "counter_items_per_call": counters,
                "recall": round(len(caught) / len(hits[1]), 3),
                "false_positive_rate": round(sum(a is not None for a in hits[0]) / len(hits[0]), 3),
                "median_calls_to_trip": statistics.median(caught) if caught else None,
                "tripped_by_kind": {kd: round(sum(v) / len(v), 2) for kd, v in sorted(by_kind.items())},
            })
    return rows


# --- the deployed rule: at most `limit` calls of one shape per fixed `window_s` window, at a given pace ---

PACES = {"fast (1-3 s/call)": (1, 3), "LLM turn (4-12 s/call)": (4, 12), "slow (15-40 s/call)": (15, 40)}


def windowed(trace, gaps, limit=5, window_s=60, run_cap=None, phase=0.0):
    """Index where the deployed breaker trips, given the seconds between calls. run_cap: also trip past
    that many calls of one shape in the whole run (one more conditional ADD in the same transaction)."""
    per_window, per_run, t = Counter(), Counter(), phase
    for i, ((tool, args), gap) in enumerate(zip(trace, gaps), 1):
        t += gap
        s = shape_signature(tool, args)
        per_window[(s, int(t // window_s))] += 1
        per_run[s] += 1
        if per_window[(s, int(t // window_s))] > limit or (run_cap and per_run[s] > run_cap):
            return i
    return None


def timing(eps, seed=11, window_s=600, run_cap=None):
    r = random.Random(seed)
    out = {}
    for pace, (lo, hi) in PACES.items():
        hits = {0: [], 1: []}
        for _, label, trace in eps:
            gaps = [r.uniform(lo, hi) for _ in trace]
            hits[label].append(windowed(trace, gaps, window_s=window_s, run_cap=run_cap,
                                        phase=r.uniform(0, window_s)) is not None)
        out[pace] = {"recall": round(sum(hits[1]) / len(hits[1]), 3),
                     "false_positive_rate": round(sum(hits[0]) / len(hits[0]), 3)}
    return out


def main():
    eps = episodes()
    t0 = time.perf_counter()
    rows = evaluate(eps)
    print(f"{len(eps)} episodes ({sum(l for _, l, _ in eps)} stuck), {time.perf_counter() - t0:.1f}s\n")
    print(f"{'detector':<30}{'k':>3}{'recall':>8}{'FPR':>7}{'calls':>7}{'items':>7}")
    for row in rows:
        if row["k"] in (5, 8):
            print(f"{row['detector']:<30}{row['k']:>3}{row['recall']:>8}{row['false_positive_rate']:>7}"
                  f"{str(row['median_calls_to_trip']):>7}{str(row['counter_items_per_call']):>7}")
    held = episodes(seed=7, stuck=HELD_OUT_STUCK)
    held_rows = [row for row in evaluate(held, thresholds=[5])]
    print("\nheld-out stuck kinds (written after the rule was frozen), k=5:")
    for row in held_rows:
        print(f"  {row['detector']:<30} recall={row['recall']}")
    print("\nshape breaker (5 per fixed window) at different agent paces:")
    pace_rows = {"60 s window (v1-v5)": timing(eps, window_s=60), "600 s window (deployed)": timing(eps, window_s=600)}
    for variant, by_pace in pace_rows.items():
        for pace, m in by_pace.items():
            print(f"  {variant:<22}{pace:<24} recall={m['recall']:<6} FPR={m['false_positive_rate']}")
    out = ROOT / "bench" / "results" / f"loops-{time.strftime('%Y%m%dT%H%M%S')}.json"
    out.write_text(json.dumps({"episodes": len(eps), "seed": 7, "rows": rows,
                               "held_out": [{k: r[k] for k in ("detector", "recall")} for r in held_rows],
                               "timing": pace_rows}, indent=2))
    print("\ntripped by kind at k=5:")
    for row in rows:
        if row["k"] == 5:
            print(f"  {row['detector']:<30}{row['tripped_by_kind']}")
    print(f"\n-> {out.relative_to(ROOT)}")


if __name__ == "__main__":
    main()
