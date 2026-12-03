from soda_postgres.common.data_sources.postgres_data_source_connection import PostgresDataSourceConnection


def test_set_query_timeout_sets_the_session_s_statement_timeout():
    updates = []
    connection = PostgresDataSourceConnection.__new__(PostgresDataSourceConnection)
    connection.execute_update = lambda sql, log_query=True: updates.append(sql)

    assert connection.set_query_timeout(65.2) is True
    assert updates == ["SET statement_timeout = 65200"]


class StreamingCursor:
    description = (("col",),)

    def __init__(self):
        self.rows = [(1,)]

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return None

    def execute(self, sql):
        pass

    def fetchmany(self, size):
        rows, self.rows = self.rows[:size], self.rows[size:]
        return rows


class StreamingDbApiConnection:
    autocommit = False

    def __init__(self):
        self.cancels = 0

    def cursor(self, name=None, withhold=False):
        return StreamingCursor()

    def cancel(self):
        self.cancels += 1


def test_a_streamed_query_is_cancellable_while_its_rows_are_read(monkeypatch):
    monkeypatch.setenv("MEMORY_OPTIMIZED_DRIVER_ENABLED", "true")
    connection = PostgresDataSourceConnection.__new__(PostgresDataSourceConnection)
    connection.connection = StreamingDbApiConnection()
    cancelled = []

    connection.execute_query_one_by_one_prefer_streaming(
        "SELECT 1", lambda row, description: cancelled.append(connection.cancel_running_query())
    )

    assert cancelled == [True] and connection.connection.cancels == 1
    assert connection.cancel_running_query() is False
