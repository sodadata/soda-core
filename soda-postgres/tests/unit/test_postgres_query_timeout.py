from soda_postgres.common.data_sources.postgres_data_source_connection import PostgresDataSourceConnection


def test_set_query_timeout_sets_the_session_s_statement_timeout():
    updates = []
    connection = PostgresDataSourceConnection.__new__(PostgresDataSourceConnection)
    connection.execute_update = lambda sql, log_query=True: updates.append(sql)

    assert connection.set_query_timeout(65.2) is True
    assert updates == ["SET statement_timeout = 65200"]
