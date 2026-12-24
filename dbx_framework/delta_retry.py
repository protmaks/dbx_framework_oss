"""Retry a Delta write that lost a race with another job writing the same table."""
import random
import time

from dbx_framework.observability import log


# Prefix of the Delta error classes of write conflicts (DELTA_CONCURRENT_APPEND, DELTA_CONCURRENT_DELETE_READ, ...).
CONFLICT = "DELTA_CONCURRENT"


def is_write_conflict(exc):
    return CONFLICT in str(exc)


def retry_write_conflict(action, name, *, attempts=6, min_delay=5, max_delay=15):
    """Run action() and return its result; only a write conflict is retried, up to attempts runs in total.

    action must be safe to repeat. The wait is random, so jobs that collided do not collide again, and grows with
    the attempt number.
    """
    for attempt in range(1, attempts + 1):
        try:
            return action()
        except Exception as exc:  # noqa: BLE001 - anything but a write conflict is raised again
            if attempt == attempts or not is_write_conflict(exc):
                raise
            log(f"{name} attempt {attempt} of {attempts}: write conflict, retrying")
            time.sleep(random.uniform(min_delay, max_delay) * attempt)
