"""Live service adapters for Stage 5.4.A.

Each adapter performs real service I/O. No adapter substitutes a local JSONL
file for a service operation; local files are only used to stage inputs,
capture raw service responses, and record observations.
"""
from config import monotonic_s, now_utc


def result(test_id, status, evidence, error=None, t0=None):
    return {
        "test_id": test_id,
        "status": status,  # passed | failed | blocked | unsupported
        "evidence": evidence,
        "error": error,
        "started_at": now_utc(),
        "duration_s": monotonic_s(t0) if t0 is not None else None,
    }


def guard(test_id, fn, t0):
    """Run an adapter, converting exceptions into preserved failed results."""
    try:
        return fn()
    except Exception as exc:
        return result(test_id, "failed", {}, f"{type(exc).__name__}: {exc}", t0=t0)
