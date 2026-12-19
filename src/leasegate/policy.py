"""In-process Cedar authorization, fail-closed.

Cedar skips a policy whose evaluation errors. For a `forbid` that means the
request is *allowed*, so any diagnostic error is treated as a deny here.
"""
import json

import cedarpy


def _cedar_str(s):
    return json.dumps(s)  # Cedar entity ids use JSON-style string escaping


def cedar_value(v):
    """Cedar has no float or null, and either one fails the whole request. Pass them as strings
    (a policy comparing them numerically then errors, which denies)."""
    if isinstance(v, dict):
        return {str(k): cedar_value(x) for k, x in v.items()}
    if isinstance(v, list):
        return [cedar_value(x) for x in v]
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
