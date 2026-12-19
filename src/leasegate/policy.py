"""In-process Cedar authorization, fail-closed.

Cedar skips a policy whose evaluation errors. For a `forbid` that means the
request is *allowed*, so any diagnostic error is treated as a deny here.
"""
import json

import cedarpy


def _cedar_str(s):
    return json.dumps(s)  # Cedar entity ids use JSON-style string escaping


def cedar_value(v):
    """Agent arguments as Cedar values. Cedar has no float or null, and either one fails the whole request:
    a whole float (0.0) becomes a Long, so `amount == 0` still matches it; other floats and null become
    strings (ordering comparisons on them error, which denies). Keys starting with "__" are refused: Cedar's
    JSON format reads {"__entity": ...} / {"__extn": ...} as typed values, which an agent could forge."""
    if isinstance(v, dict):
        if any(str(k).startswith("__") for k in v):
            raise ValueError("argument keys starting with '__' are not allowed")
        return {str(k): cedar_value(x) for k, x in v.items()}
    if isinstance(v, list):
        return [cedar_value(x) for x in v]
    if isinstance(v, float) and v.is_integer() and abs(v) < 2 ** 63:
        return int(v)
    if v is None or isinstance(v, float):
        return json.dumps(v)
    return v


class Policy:
    def __init__(self, policies_text):
        self.policies = policies_text

    def authorize(self, agent, tool, context):
        try:
            result = cedarpy.is_authorized(
                {
                    "principal": f"Agent::{_cedar_str(agent)}",
                    "action": 'Action::"call"',
                    "resource": f"Tool::{_cedar_str(tool)}",
                    "context": cedar_value(context),
                },
                self.policies,
                [],
            )
        except Exception as e:  # malformed input must deny, not 500
            return False, [f"{type(e).__name__}: {e}"]
        errors = list(result.diagnostics.errors)
        return result.allowed and not errors, errors
