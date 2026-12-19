"""DynamoDB Streams -> S3 NDJSON, partitioned by day, for Athena.

Rows are step transitions: COMPLETED and UNKNOWN (new images), and REFUNDED when an
unsettled step is deleted (a refund because the tool never ran, or `resolve --not-ran`).
The stack's stream filter delivers only those, and the handler checks again. A retried
batch can write the same events twice under a new key, and a step can have several
rows (UNKNOWN, then COMPLETED); audit queries keep the row with the highest `seq` per
(run, step). `seq` is "<stream time, 12 digits>.<stream sequence number, 40 digits>", so it
sorts as a string: stream time orders across shards (sequence numbers only order within one)
and needs no Lambda clock, and the sequence number orders two changes in the same second.
"""
import json
import os
import time
import uuid

import boto3

_s3 = None


def to_event(image, state=None, ended_at=None, seq=None):
    def s(k):
        return image[k]["S"] if k in image else None

    def n(k):
        return int(image[k]["N"]) if k in image else None

    return {
        "run": s("pk")[len("RUN#"):], "step": int(s("sk")[len("STEP#"):]), "state": state or s("state"),
        "attempt": s("attempt"), "agent": s("agent"), "tenant": s("tenant"), "tool": s("tool"),
        "cost_micros": n("cost"), "started_at": n("started_at"), "ended_at": ended_at or n("ended_at"),
        "error": s("error"), "seq": seq,
    }


def handler(event, context=None):
    global _s3
    rows = []
    for rec in event.get("Records", []):
        ddb = rec.get("dynamodb", {})
        removed = rec.get("eventName") == "REMOVE"
        image = ddb.get("OldImage" if removed else "NewImage", {})
        state = image.get("state", {}).get("S")
        if not image.get("sk", {}).get("S", "").startswith("STEP#"):
            continue
        seq = f"{int(ddb.get('ApproximateCreationDateTime', time.time())):012d}.{ddb.get('SequenceNumber', '').zfill(40)}"
        # A deleted unsettled step was refunded. A TTL removal of a COMPLETED step is not an event.
        if removed and state in ("IN_FLIGHT", "UNKNOWN"):
            rows.append(to_event(image, "REFUNDED", int(ddb.get("ApproximateCreationDateTime", time.time())), seq))
        elif not removed and state in ("COMPLETED", "UNKNOWN"):
            rows.append(to_event(image, seq=seq))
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
