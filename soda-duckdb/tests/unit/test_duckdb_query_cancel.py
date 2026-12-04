import threading
import time

import duckdb
from soda_duckdb.common.data_sources.duckdb_data_source import (
    DuckDBDataSourceConnection,
    DuckDBDataSourceConnectionWrapper,
)


def test_a_running_query_is_interrupted_from_another_thread():
    connection = DuckDBDataSourceConnection.__new__(DuckDBDataSourceConnection)
    connection.name = "duckdb"
    connection.connection = DuckDBDataSourceConnectionWrapper(duckdb.connect())
    outcome = {}

    def run():
        try:
            connection.execute_query("SELECT count(*) FROM range(1000000000000) a", log_query=False)
        except Exception as e:
            outcome["error"] = e

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    # an interrupt that arrives before DuckDB has started the query is lost, so give it time to start
    time.sleep(0.5)
    assert connection.cancel_running_query() is True
    thread.join(10)

    assert not thread.is_alive() and isinstance(outcome["error"], duckdb.InterruptException)


def test_duckdb_has_no_query_timeout():
    connection = DuckDBDataSourceConnection.__new__(DuckDBDataSourceConnection)

    assert connection.set_query_timeout(60) is False
