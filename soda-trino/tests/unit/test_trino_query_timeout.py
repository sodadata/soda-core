from soda_trino.common.data_sources.trino_data_source_connection import TrinoDataSourceConnection


def test_set_query_timeout_sets_the_session_s_statement_timeout():
    updates = []
    connection = TrinoDataSourceConnection.__new__(TrinoDataSourceConnection)
    connection.execute_update = lambda sql, log_query=True: updates.append(sql)

    assert connection.set_query_timeout(65.2) is True
    assert updates == ["SET SESSION query_max_execution_time = '66s'"]
