from soda_databricks.common.data_sources.databricks_data_source_connection import DatabricksDataSourceConnection


def test_set_query_timeout_sets_the_session_s_statement_timeout():
    updates = []
    connection = DatabricksDataSourceConnection.__new__(DatabricksDataSourceConnection)
    connection.execute_update = lambda sql, log_query=True: updates.append(sql)

    assert connection.set_query_timeout(65.2) is True
    assert updates == ["SET STATEMENT_TIMEOUT = 66"]
