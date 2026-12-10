"""DataSourceConnection.cancel_running_query and set_query_timeout: the base behaviour every data source inherits."""

from __future__ import annotations

import threading
from types import SimpleNamespace

import pytest
from soda_core.common.data_source_connection import (
    DataSourceConnection,
    query_timeout_milliseconds,
    query_timeout_seconds,
)


class BlockingCursor:
    """Its execute blocks until cancelled (raising, as drivers do) or released."""

    def __init__(self, has_cancel: bool):
        self.started = threading.Event()
        self.released = threading.Event()
        self.cancelled = False
        self.description = [SimpleNamespace(name="x")]
        if has_cancel:
            self.cancel = self._cancel

    def _cancel(self) -> None:
        self.cancelled = True
        self.released.set()

    def execute(self, sql: str) -> None:
        self.started.set()
        assert self.released.wait(5)
        if self.cancelled:
            raise RuntimeError("query cancelled")

    def fetchall(self):
        return [(1,)]

    def fetchone(self):
        return None

    def close(self) -> None:
        pass


class FakeDbApiConnection:
    def __init__(self, cursor: BlockingCursor, has_cancel: bool = False):
        self._cursor = cursor
        self.cancelled = False
        if has_cancel:
            self.cancel = self._cancel

    def _cancel(self) -> None:
        self.cancelled = True
        self._cursor.cancelled = True
        self._cursor.released.set()

    def cursor(self) -> BlockingCursor:
        return self._cursor

    def commit(self) -> None:
        pass


class FakeConnection(DataSourceConnection):
    def _create_connection(self, connection_yaml_dict):
        raise AssertionError("never opened")


def connection_over(dbapi_connection) -> FakeConnection:
    connection = FakeConnection.__new__(FakeConnection)
    connection.name = "fake"
    connection.connection = dbapi_connection
    return connection


def run_in_thread(target) -> tuple[threading.Thread, dict]:
    outcome: dict = {}

    def run():
        try:
            outcome["value"] = target()
        except Exception as e:
            outcome["error"] = e

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread, outcome


@pytest.mark.parametrize(
    "execute",
    [
        lambda c: c.execute_query("SELECT 1"),
        lambda c: c.execute_update("UPDATE t SET x = 1"),
        lambda c: c.execute_query_one_by_one("SELECT 1", lambda row, description: None),
        lambda c: c.execute_query_iterate("SELECT 1").__enter__(),
    ],
    ids=["execute_query", "execute_update", "execute_query_one_by_one", "execute_query_iterate"],
)
def test_a_running_query_is_cancelled_through_its_cursor_from_another_thread(execute):
    cursor = BlockingCursor(has_cancel=True)
    connection = connection_over(FakeDbApiConnection(cursor))

    thread, outcome = run_in_thread(lambda: execute(connection))
    assert cursor.started.wait(5)

    assert connection.cancel_running_query() is True
    thread.join(5)
    assert cursor.cancelled and "query cancelled" in str(outcome["error"])
    # nothing is running any more
    assert connection.cancel_running_query() is False


def test_the_connection_s_cancel_is_used_when_the_cursor_has_none():
    cursor = BlockingCursor(has_cancel=False)
    dbapi_connection = FakeDbApiConnection(cursor, has_cancel=True)
    connection = connection_over(dbapi_connection)

    thread, outcome = run_in_thread(lambda: connection.execute_query("SELECT 1"))
    assert cursor.started.wait(5)

    assert connection.cancel_running_query() is True
    thread.join(5)
    assert dbapi_connection.cancelled and "error" in outcome


def test_a_driver_that_cannot_cancel_answers_false_and_the_query_runs_on():
    cursor = BlockingCursor(has_cancel=False)
    connection = connection_over(FakeDbApiConnection(cursor))

    thread, outcome = run_in_thread(lambda: connection.execute_query("SELECT 1"))
    assert cursor.started.wait(5)

    assert connection.cancel_running_query() is False
    cursor.released.set()
    thread.join(5)
    assert outcome["value"].rows == [(1,)]


class CancellableCursor:
    def __init__(self):
        self.cancels = 0

    def cancel(self) -> None:
        self.cancels += 1


def test_a_query_stays_cancellable_after_a_query_run_inside_it_has_ended():
    # a row callback, or the body of execute_query_iterate, runs queries of its own on the same connection
    connection = connection_over(FakeDbApiConnection(BlockingCursor(has_cancel=False)))
    outer, inner = CancellableCursor(), CancellableCursor()

    connection._track_running_query(outer, "SELECT outer")
    connection._track_running_query(inner, "SELECT inner")
    assert connection.cancel_running_query() is True
    assert (outer.cancels, inner.cancels) == (0, 1)

    connection._end_running_query(inner)
    assert connection.cancel_running_query() is True
    assert (outer.cancels, inner.cancels) == (1, 1)

    connection._end_running_query(outer)
    assert connection.cancel_running_query() is False


def test_nothing_to_cancel_before_any_query():
    connection = connection_over(FakeDbApiConnection(BlockingCursor(has_cancel=True)))

    assert connection.cancel_running_query() is False


def test_the_base_has_no_query_timeout():
    assert connection_over(FakeDbApiConnection(BlockingCursor(has_cancel=True))).set_query_timeout(60) is False


@pytest.mark.parametrize(
    "seconds, milliseconds, whole_seconds",
    [(60, 60_000, 60), (0.0001, 1, 1), (1.2, 1200, 2), (65.0004, 65_001, 66)],
)
def test_timeouts_round_up_and_never_to_zero(seconds, milliseconds, whole_seconds):
    assert query_timeout_milliseconds(seconds) == milliseconds
    assert query_timeout_seconds(seconds) == whole_seconds


@pytest.mark.parametrize("seconds", [0, -1, float("nan"), float("inf")])
def test_a_timeout_that_is_not_positive_and_finite_is_refused(seconds):
    with pytest.raises(ValueError, match="must be positive"):
        query_timeout_seconds(seconds)
    with pytest.raises(ValueError, match="must be positive"):
        query_timeout_milliseconds(seconds)
