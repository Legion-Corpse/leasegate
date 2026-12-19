"""Call signatures for loop detection.

exact_signature: the tool and its arguments, byte for byte (after key sorting).
shape_signature: the same call with the parts a stuck agent tends to vary taken out. Inside strings,
    retry counters ("attempt 3", "try #4") and timestamps are removed; case, punctuation, word order and
    filler words are ignored. "Search flights SEA->JFK, attempt 3" and "please search JFK SEA flights
    attempt 4" share a shape. Every other number is kept: IDs, paths, dates, amounts and pages are usually
    the payload, and masking them made pagination, batch arithmetic and ID lookups look like loops
    (bench/loops/eval.py).
"""
import hashlib
import json
import re

FILLER = {"a", "an", "the", "please", "again", "now", "try", "retry", "attempt", "once", "more", "just"}
# What a stuck agent bumps between identical requests: retry counters and timestamps.
# Times of day go; dates stay (a daily sweep is not a loop). The bare H:MM rule can't follow a digit, dot
# or colon, so "10.0.0.1:80" and ratios keep their numbers.
# Each gap has one \s*, so a long run of spaces has one way to match (two adjacent \s* backtrack quadratically).
_VARYING = re.compile(r"\b(?:attempt|try|retry|round|iteration|take)\s*(?:(?:no\.?|number|#)\s*)?\d+"
                      r"|(?<=\d{4}-\d{2}-\d{2})[t ]\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?(?:z|[+-]\d{2}:?\d{2})?"
                      r"|(?<![\d.:])\b\d{1,2}:\d{2}(?::\d{2})?\b(?![.:]?\d)")


def _canon(v):
    return json.dumps(v, sort_keys=True, separators=(",", ":"))


def exact_signature(tool, args):
    return hashlib.sha256(_canon({"tool": tool, "args": args}).encode()).hexdigest()


def _shape(v):
    if isinstance(v, (bool, int, float)) or v is None:
        return v
    if isinstance(v, str):
        words = _VARYING.sub(" ", v.lower())
        return " ".join(sorted({w for w in re.findall(r"\w+", words) if w not in FILLER}))
    if isinstance(v, dict):
        return {str(k): _shape(x) for k, x in v.items()}
    if isinstance(v, list):
        return [_shape(x) for x in v]
    return str(v)


def shape_signature(tool, args):
    return hashlib.sha256(_canon({"tool": tool, "args": _shape(args)}).encode()).hexdigest()

