"""Error classification and bounded retry.

SOURCE_DATA            bad input     -> quarantine, no retry, ask the data owner
TRANSIENT_TECHNICAL    flaky infra   -> bounded retry with backoff, then escalate
DOWNSTREAM_DEPENDENCY  missing table / permission -> no retry, hold and operator review
"""
import time

TRANSIENT = ("timeout", "timed out", "temporarily", "throttl", "connection reset",
             "503", "429", "concurrent", "try again")
DOWNSTREAM = ("table_or_view_not_found", "insufficient_privileges", "permission",
              "does not exist", "not found", "schema_not_found")

PLAYBOOK = [
    ("SOURCE_DATA", "Malformed value, missing required field, unreadable PDF, conflicting duplicate",
     "Quarantine the record with reason and source path. Never retry. Hold the batch for review if quarantine exceeds the limit.", "No", "Yes", "If batch held"),
    ("TRANSIENT_TECHNICAL", "Timeout, throttling, concurrent write conflict",
     "Retry up to 2 times with exponential backoff (writes are idempotent). Escalate if still failing.", "Yes (max 2)", "No", "After retries fail"),
    ("DOWNSTREAM_DEPENDENCY", "Target table or view missing, permission denied",
     "Do not retry blindly. Stop the batch, keep Bronze evidence, ask the operator to fix the dependency, then replay.", "No", "No", "Always"),
    ("INTERNAL_ERROR", "Unexpected exception in pipeline code",
     "Do not retry. Keep Bronze evidence, fix the code, and the next run resumes the failed batch.", "No", "No", "Always"),
]


def classify_error(exc):
    m = f"{type(exc).__name__}: {exc}".lower()
    if isinstance(exc, (TimeoutError, ConnectionError)) or any(h in m for h in TRANSIENT):
        return "TRANSIENT_TECHNICAL"
    if any(h in m for h in DOWNSTREAM):
        return "DOWNSTREAM_DEPENDENCY"
    if isinstance(exc, ValueError):      # includes JSON and unicode decode errors
        return "SOURCE_DATA"
    return "INTERNAL_ERROR"


def with_retry(fn, max_retries=2, base_delay=0.5):
    """Run fn(); retry only transient errors. Returns (result, retry_count)."""
    attempt = 0
    while True:
        try:
            return fn(), attempt
        except Exception as e:  # noqa: BLE001
            if classify_error(e) != "TRANSIENT_TECHNICAL" or attempt >= max_retries:
                e.retry_count = attempt
                raise
            attempt += 1
            time.sleep(base_delay * 2 ** (attempt - 1))
