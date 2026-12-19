"""DynamoDB Streams -> S3 NDJSON, partitioned by day, for Athena.

Only finished steps are written (COMPLETED / UNKNOWN). The stream filter in the
stack already drops non-STEP items. A retried batch can write the same events
twice under a new key; audit queries dedupe on (run, step).
"""
import json
import os
import time
import uuid

import boto3

_s3 = None


def to_event(image):
    def s(k):
        return image[k]["S"] if k in image else None

    def n(k):
        return int(image[k]["N"]) if k in image else None

    return {
        "run": s("pk")[len("RUN#"):], "step": int(s("sk")[len("STEP#"):]), "state": s("state"),
        "agent": s("agent"), "tenant": s("tenant"), "tool": s("tool"), "cost_micros": n("cost"),
        "started_at": n("started_at"), "ended_at": n("ended_at"), "error": s("error"),
    }


def handler(event, context=None):
    global _s3
    rows = []
    for rec in event.get("Records", []):
        image = rec.get("dynamodb", {}).get("NewImage")
        if not image or not image.get("sk", {}).get("S", "").startswith("STEP#"):
            continue
        if image.get("state", {}).get("S") in ("COMPLETED", "UNKNOWN"):
            rows.append(to_event(image))
    if not rows:
        return {"written": 0}
    _s3 = _s3 or boto3.client("s3")
    by_day = {}
    for r in rows:  # a batch can straddle midnight: each row goes to its own day's partition
        by_day.setdefault(time.strftime("%Y-%m-%d", time.gmtime(r["ended_at"] or time.time())), []).append(r)
    for day, day_rows in by_day.items():
        _s3.put_object(
            Bucket=os.environ["AUDIT_BUCKET"],
            Key=f"audit/steps/dt={day}/{uuid.uuid4().hex}.json",
            Body="\n".join(json.dumps(r) for r in day_rows).encode(),
            ContentType="application/x-ndjson",
        )
    return {"written": len(rows)}
