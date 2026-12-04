from types import SimpleNamespace

from soda_sqlserver.common.data_sources.sqlserver_data_source_connection import SqlServerDataSourceConnection


def test_set_query_timeout_sets_pyodbc_s_query_timeout_in_whole_seconds():
    connection = SqlServerDataSourceConnection.__new__(SqlServerDataSourceConnection)
    connection.connection = SimpleNamespace(timeout=0)

    assert connection.set_query_timeout(65.2) is True
    assert connection.connection.timeout == 66
