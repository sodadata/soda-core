from soda_snowflake.common.data_sources.snowflake_data_source_connection import SnowflakeDataSourceConnection


def test_set_query_timeout_sets_the_session_s_statement_timeout():
    updates = []
    connection = SnowflakeDataSourceConnection.__new__(SnowflakeDataSourceConnection)
    connection.execute_update = lambda sql, log_query=True: updates.append(sql)

    assert connection.set_query_timeout(65.2) is True
    assert updates == ["ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 66"]


class FakeSnowflakeConnection:
    def __init__(self):
        self.cancels = []

    def _cancel_query(self, sql, request_id):
        self.cancels.append((sql, request_id))


def test_a_running_query_is_cancelled_by_the_request_id_it_was_sent_with():
    connection = SnowflakeDataSourceConnection.__new__(SnowflakeDataSourceConnection)
    connection.connection = FakeSnowflakeConnection()
    cursor = type("Cursor", (), {"_request_id": "req-1"})()
    connection._track_running_query(cursor, "\n  SELECT 1\n")

    assert connection.cancel_running_query() is True
    assert connection.connection.cancels == [("SELECT 1", "req-1")]


def test_a_cursor_that_has_not_sent_its_query_yet_cannot_be_cancelled():
    connection = SnowflakeDataSourceConnection.__new__(SnowflakeDataSourceConnection)
    connection.connection = FakeSnowflakeConnection()
    connection._track_running_query(object(), "SELECT 1")

    assert connection.cancel_running_query() is False and connection.connection.cancels == []


def test_a_connector_without_its_private_cancel_cannot_cancel():
    connection = SnowflakeDataSourceConnection.__new__(SnowflakeDataSourceConnection)
    connection.connection = object()
    connection._track_running_query(type("Cursor", (), {"_request_id": "req-1"})(), "SELECT 1")

    assert connection.cancel_running_query() is False


class StreamingCursor:
    _request_id = "req-2"
    description = (("COL",),)
    rowcount = 1

    def execute(self, sql):
        pass

    def get_result_batches(self):
        return [type("Batch", (), {"create_iter": lambda self, connection: iter([(1,)])})()]

    def close(self):
        pass


def test_a_streamed_query_is_cancellable_while_its_rows_are_read(monkeypatch):
    monkeypatch.setenv("MEMORY_OPTIMIZED_DRIVER_ENABLED", "true")
    connection = SnowflakeDataSourceConnection.__new__(SnowflakeDataSourceConnection)
    connection.connection = FakeSnowflakeConnection()
    connection.connection.cursor = StreamingCursor
    cancelled = []

    connection.execute_query_one_by_one_prefer_streaming(
        "SELECT 1", lambda row, description: cancelled.append(connection.cancel_running_query())
    )

    assert cancelled == [True] and connection.connection.cancels == [("SELECT 1", "req-2")]
    assert connection.cancel_running_query() is False
