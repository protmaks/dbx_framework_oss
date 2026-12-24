"""Tests for the retry of Delta write conflicts."""
from types import SimpleNamespace

import pytest

from dbx_framework import delta_retry, distribution


CONFLICT = "[DELTA_CONCURRENT_APPEND] Files were added by a concurrent update"


@pytest.fixture
def sleeps(monkeypatch):
    calls = []
    # The name in the module, not time.sleep itself: background threads of other tests sleep too.
    monkeypatch.setattr(delta_retry, "time", SimpleNamespace(sleep=calls.append))
    return calls


def failing(errors, calls):
    """An action that raises the errors one by one, then succeeds."""
    left = list(errors)

    def action():
        calls.append(1)
        if left:
            raise left.pop(0)
        return "done"
    return action


def test_a_write_conflict_is_retried_until_it_succeeds(sleeps):
    calls = []
    action = failing([RuntimeError(CONFLICT), RuntimeError(CONFLICT)], calls)
    assert delta_retry.retry_write_conflict(action, "mark sent") == "done"
    assert len(calls) == 3
    assert 5 <= sleeps[0] <= 15 and 10 <= sleeps[1] <= 30


def test_another_error_is_raised_at_once(sleeps):
    calls = []
    with pytest.raises(RuntimeError, match="TABLE_OR_VIEW_NOT_FOUND"):
        delta_retry.retry_write_conflict(failing([RuntimeError("[TABLE_OR_VIEW_NOT_FOUND]")], calls), "mark sent")
    assert len(calls) == 1 and not sleeps


def test_attempts_are_limited(sleeps):
    calls = []
    with pytest.raises(RuntimeError, match="DELTA_CONCURRENT_APPEND"):
        delta_retry.retry_write_conflict(failing([RuntimeError(CONFLICT)] * 9, calls), "mark sent", attempts=3)
    assert len(calls) == 3 and len(sleeps) == 2


def test_the_stamp_of_delivered_rows_is_retried_on_a_conflict(sleeps):
    # The file is out already: a lost stamp would send the same rows again on the next run.
    calls, queries = [], []
    action = failing([RuntimeError(CONFLICT), RuntimeError(CONFLICT)], calls)

    def sql(query, args):
        queries.append((query, args))
        return action()

    config = {"filter": {"region": "NORTH"}, "row_key": "order_id"}
    distribution.mark_sent(SimpleNamespace(sql=sql), "main.gold.orders", config, "now")
    assert len(queries) == 3 and queries[0] == queries[1] == queries[2]
    assert "MERGE INTO main.gold.orders" in queries[0][0]
    assert queries[0][1] == {"filter_0": "NORTH", "sent_at": "now"}
