"""Unit tests for ``execute_query_iterate`` and its ``streaming`` option.

The fake cursors count the rows they hand out, so the tests can check how many rows
have come from the database at each point without depending on how the connection
sizes its fetches.
"""

from __future__ import annotations

import contextlib
import gc
import weakref
from unittest.mock import MagicMock

import psycopg
import pytest
from soda_core.common.data_source_connection import DataSourceConnection
from soda_core.common.data_source_results import QueryResultIterator
from soda_core.common.exceptions import StreamingNotSupportedError
from soda_postgres.common.data_sources.postgres_data_source_connection import PostgresDataSourceConnection


class _FakeCursor:
    def __init__(self, rows: list[tuple], description=(("col", None),)):
        self._rows = list(rows)
        self.description = description
        self.rowcount = len(rows)
        self.rows_fetched = 0
        self.executed: list[str] = []
        self.closed = False

    def execute(self, sql):
        self.executed.append(sql)

    def fetchone(self):
        if not self._rows:
            return None
        self.rows_fetched += 1
        return self._rows.pop(0)

    def fetchmany(self, size):
        batch, self._rows = self._rows[:size], self._rows[size:]
        self.rows_fetched += len(batch)
        return batch

    def close(self):
        self.closed = True

    def __enter__(self):
        return self

    def __exit__(self, *exc_info):
        self.close()


class _Payload:
    """A column value that a test can hold a weak reference to."""


def _rows_with_payloads(count: int) -> tuple[list[tuple], list[weakref.ref]]:
    rows = [(_Payload(),) for _ in range(count)]
    return rows, [weakref.ref(row[0]) for row in rows]


def _alive(refs: list[weakref.ref]) -> int:
    gc.collect()
    return sum(ref() is not None for ref in refs)


class _PlainConnection(DataSourceConnection):
    """The base connection, on a fake DB-API connection."""

    def __init__(self, cursor: _FakeCursor):
        self.name = "plain"
        self.connection = MagicMock()
        self.connection.cursor.return_value = cursor

    def _create_connection(self, config):  # pragma: no cover - never called
        raise AssertionError


def _postgres(cursor: _FakeCursor, autocommit: bool = False) -> PostgresDataSourceConnection:
    connection = PostgresDataSourceConnection.__new__(PostgresDataSourceConnection)
    connection.name = "postgres"
    connection.connection = MagicMock()
    connection.connection.autocommit = autocommit
    connection.connection.cursor.return_value = cursor
    return connection


class TestQueryResultIterator:
    def test_reads_the_cursor_by_default(self):
        iterator = QueryResultIterator(_FakeCursor([(1,), (2,)]), format_row=tuple)

        assert list(iterator) == [(1,), (2,)]

    def test_reads_the_rows_it_is_given_and_formats_them(self):
        cursor = _FakeCursor([("from the cursor",)])

        iterator = QueryResultIterator(
            cursor, format_row=lambda row: (row[0] * 10,), rows=(row for row in [(1,), (2,)])
        )

        assert list(iterator) == [(10,), (20,)]
        assert cursor.rows_fetched == 0

    def test_batches_split_the_rows_and_keep_the_last_short_one(self):
        iterator = QueryResultIterator(_FakeCursor([(1,), (2,), (3,), (4,), (5,)]), format_row=tuple)

        assert list(iterator.batches(2)) == [[(1,), (2,)], [(3,), (4,)], [(5,)]]

    def test_batches_read_on_from_where_iteration_stopped(self):
        iterator = QueryResultIterator(_FakeCursor([(1,), (2,), (3,)]), format_row=tuple)

        assert next(iterator) == (1,)
        assert list(iterator.batches(10)) == [[(2,), (3,)]]
        assert list(iterator) == []

    def test_batches_of_an_empty_result_are_none(self):
        iterator = QueryResultIterator(_FakeCursor([]), format_row=tuple)

        assert list(iterator.batches(10)) == []

    @pytest.mark.parametrize("max_rows", [0, -1])
    def test_batches_refuse_a_size_below_one_before_reading(self, max_rows):
        iterator = QueryResultIterator(_FakeCursor([(1,)]), format_row=tuple)

        with pytest.raises(ValueError):
            iterator.batches(max_rows)
        assert list(iterator) == [(1,)]

    def test_reading_after_close_raises_and_fetches_nothing(self):
        cursor = _FakeCursor([(1,), (2,)])
        iterator = QueryResultIterator(cursor, format_row=tuple)
        next(iterator)

        iterator.close()

        with pytest.raises(ValueError, match="closed"):
            next(iterator)
        with pytest.raises(ValueError, match="closed"):
            list(iterator.batches(10))
        assert cursor.rows_fetched == 1

    def test_reading_after_a_failed_read_raises_instead_of_ending_the_rows(self):
        def rows_failing_after_the_first():
            yield (1,)
            raise RuntimeError("fetch failed")

        iterator = QueryResultIterator(_FakeCursor([]), format_row=tuple, rows=rows_failing_after_the_first())
        next(iterator)

        with pytest.raises(RuntimeError, match="fetch failed"):
            next(iterator)
        with pytest.raises(ValueError, match="a read failed"):
            next(iterator)
        with pytest.raises(ValueError, match="a read failed"):
            list(iterator.batches(10))

    def test_columns_outlive_a_cursor_that_loses_its_description(self):
        cursor = _FakeCursor([], description=(("id", 23),))
        iterator = QueryResultIterator(cursor, format_row=tuple)

        cursor.description = None

        assert iterator.columns == {"id": 23}

    def test_close_lets_go_of_rows_fetched_but_not_read(self):
        rows, refs = _rows_with_payloads(4)
        iterator = QueryResultIterator(_FakeCursor([]), format_row=tuple, rows=(row for row in rows))
        del rows
        next(iterator)

        iterator.close()

        assert _alive(refs) == 0


class TestExecuteQueryIterate:
    def test_without_streaming_reads_every_row_and_closes_the_cursor(self):
        cursor = _FakeCursor([(1,), (2,)])
        connection = _PlainConnection(cursor)

        with connection.execute_query_iterate("SELECT 1") as rows:
            assert list(rows) == [(1,), (2,)]

        assert cursor.executed == ["SELECT 1"]
        assert cursor.closed

    def test_without_streaming_reading_after_the_block_raises(self):
        cursor = _FakeCursor([(1,), (2,)])
        connection = _PlainConnection(cursor)

        with connection.execute_query_iterate("SELECT 1") as rows:
            next(rows)

        with pytest.raises(ValueError, match="closed"):
            next(rows)
        assert cursor.rows_fetched == 1

    def test_streaming_on_a_connection_that_cannot_stream_raises_before_running_the_query(self):
        cursor = _FakeCursor([(1,)])
        connection = _PlainConnection(cursor)

        with pytest.raises(StreamingNotSupportedError):
            with connection.execute_query_iterate("SELECT 1", streaming=True):
                pass  # pragma: no cover - never entered

        assert cursor.executed == []


class TestPostgresStreaming:
    def test_returns_the_columns_and_every_row_in_order_and_closes_the_cursor(self):
        cursor = _FakeCursor([(i,) for i in range(2500)], description=(("id", 23),))
        connection = _postgres(cursor)

        with connection.execute_query_iterate("SELECT id FROM t", streaming=True) as rows:
            assert rows.columns == {"id": 23}
            assert list(rows) == [(i,) for i in range(2500)]

        assert cursor.executed == ["SELECT id FROM t"]
        assert cursor.closed

    def test_rows_come_from_the_database_as_the_caller_reads_them(self):
        cursor = _FakeCursor([(i,) for i in range(2500)])
        connection = _postgres(cursor)

        with connection.execute_query_iterate("SELECT 1", streaming=True) as rows:
            assert cursor.rows_fetched == 0
            assert next(rows) == (0,)
            assert cursor.rows_fetched < 2500
            assert [row for batch in rows.batches(100) for row in batch] == [(i,) for i in range(1, 2500)]

        assert cursor.rows_fetched == 2500

    def test_the_cursor_is_closed_once_the_last_row_is_read(self):
        cursor = _FakeCursor([(1,), (2,)])
        connection = _postgres(cursor)

        with connection.execute_query_iterate("SELECT 1", streaming=True) as rows:
            assert list(rows) == [(1,), (2,)]
            assert cursor.closed

    @pytest.mark.parametrize("leave_by_error", [False, True], ids=["normal exit", "caller error"])
    def test_leaving_early_lets_go_of_fetched_rows_and_fetches_no_more(self, leave_by_error):
        rows_in_table, refs = _rows_with_payloads(30)
        cursor = _FakeCursor(rows_in_table)
        del rows_in_table
        connection = _postgres(cursor)

        with pytest.raises(KeyError) if leave_by_error else contextlib.nullcontext():
            with connection.execute_query_iterate("SELECT 1", streaming=True) as rows:
                next(rows)
                next(rows)
                if leave_by_error:
                    raise KeyError("caller")

        rows_fetched = cursor.rows_fetched
        assert 2 <= rows_fetched < 30
        assert _alive(refs[:rows_fetched]) == 0
        with pytest.raises(ValueError, match="closed"):
            next(rows)
        assert cursor.rows_fetched == rows_fetched
        assert cursor.closed

    def test_autocommit_connection_raises_instead_of_buffering(self):
        cursor = _FakeCursor([(1,)])
        connection = _postgres(cursor, autocommit=True)

        with pytest.raises(StreamingNotSupportedError, match="autocommit"):
            with connection.execute_query_iterate("SELECT 1", streaming=True):
                pass  # pragma: no cover - never entered

        assert cursor.executed == []

    def test_a_failed_fetch_rolls_back_and_raises(self):
        cursor = _FakeCursor([(1,)])
        cursor.fetchmany = MagicMock(side_effect=psycopg.errors.QueryCanceled("canceled"))
        connection = _postgres(cursor)

        with pytest.raises(psycopg.errors.QueryCanceled):
            with connection.execute_query_iterate("SELECT 1", streaming=True) as rows:
                list(rows)

        connection.connection.rollback.assert_called_once()
        assert cursor.closed

    @pytest.mark.parametrize(
        "caller_error",
        [KeyError("caller"), psycopg.errors.UniqueViolation("caller")],
        ids=["any error", "psycopg error"],
    )
    def test_an_error_of_the_caller_does_not_roll_back(self, caller_error):
        cursor = _FakeCursor([(1,)])
        connection = _postgres(cursor)

        with pytest.raises(type(caller_error)):
            with connection.execute_query_iterate("SELECT 1", streaming=True):
                raise caller_error

        connection.connection.rollback.assert_not_called()
        assert cursor.closed
