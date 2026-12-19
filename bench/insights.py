"""Gateway-side latency for a time window, from the gateway's own log lines and Lambda REPORT lines.

  python bench/insights.py --since 180            # the last 3 minutes
  python bench/insights.py --start 1734567890 --end 1734568010

Overhead = time inside the gateway minus time waiting on the tool server (logged per call).
"""
import argparse
import json
import sys
import time
from pathlib import Path

import boto3

QUERIES = {
    "overhead": 'filter event = "call" | stats count(*) as calls, pct(overhead_ms, 50) as p50, '
                'pct(overhead_ms, 90) as p90, pct(overhead_ms, 99) as p99, max(overhead_ms) as max, '
                'pct(upstream_ms, 50) as upstream_p50, pct(upstream_ms, 99) as upstream_p99',
    "duration": 'filter @type = "REPORT" | stats count(*) as invocations, pct(@duration, 50) as p50, '
                'pct(@duration, 99) as p99, max(@duration) as max, max(@maxMemoryUsed) / 1000000 as peak_mb',
    "cold_starts": 'filter @type = "REPORT" and ispresent(@initDuration) | stats count(*) as n, '
                   'pct(@initDuration, 50) as p50, max(@initDuration) as max',
}


def run(logs, group, start, end, query):
    qid = logs.start_query(logGroupName=group, startTime=start, endTime=end, queryString=query)["queryId"]
    while True:
        r = logs.get_query_results(queryId=qid)
        if r["status"] in ("Complete", "Failed", "Cancelled", "Timeout"):
            rows = [{f["field"]: f["value"] for f in row} for row in r["results"]]
            return rows[0] if rows else {}
        time.sleep(1)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--since", type=int, help="seconds back from now")
    ap.add_argument("--start", type=int)
    ap.add_argument("--end", type=int)
    ap.add_argument("--label", default="")
    a = ap.parse_args()
    end = a.end or int(time.time())
    start = a.start or end - (a.since or 300)
    logs = boto3.client("logs")
    groups = [g["logGroupName"] for g in logs.describe_log_groups(logGroupNamePrefix="LeaseGate-GatewayLogs")["logGroups"]]
    if not groups:
        sys.exit("no LeaseGate-GatewayLogs* log group in this region")
    out = {"label": a.label, "start": start, "end": end,
           **{name: run(logs, groups[0], start, end, q) for name, q in QUERIES.items()}}
    print(json.dumps(out, indent=2))
    path = Path(__file__).resolve().parent / "results" / f"insights-{time.strftime('%Y%m%dT%H%M%S')}.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
