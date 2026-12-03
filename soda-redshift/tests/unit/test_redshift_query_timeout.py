from soda_redshift.common.data_sources.redshift_data_source_connection import RedshiftDataSourceConnection


def test_set_query_timeout_sets_the_session_s_statement_timeout():
    updates = []
    connection = RedshiftDataSourceConnection.__new__(RedshiftDataSourceConnection)
    connection.execute_update = lambda sql, log_query=True: updates.append(sql)

    assert connection.set_query_timeout(65.2) is True
    assert updates == ["SET statement_timeout TO 65200"]
