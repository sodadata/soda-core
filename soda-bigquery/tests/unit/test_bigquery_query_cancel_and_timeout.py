from google.cloud import bigquery
from soda_bigquery.common.data_sources.bigquery_data_source_connection import BigQueryDataSourceConnection


class FakeClient:
    def __init__(self):
        self.default_query_job_config = bigquery.QueryJobConfig(labels={"team": "dq"})
        self.cancelled = []

    def cancel_job(self, job_id, location=None):
        self.cancelled.append((job_id, location))


class RecordingCursor:
    def __init__(self):
        self.calls = []

    def execute(self, sql, job_id=None):
        self.calls.append((sql, job_id))


def connection_with(client: FakeClient) -> BigQueryDataSourceConnection:
    connection = BigQueryDataSourceConnection.__new__(BigQueryDataSourceConnection)
    connection.client = client
    connection.location = "EU"
    return connection


def test_set_query_timeout_sets_the_job_timeout_on_the_default_job_config():
    client = FakeClient()

    assert connection_with(client).set_query_timeout(65.2) is True
    # the job config keeps it in the API's string form
    assert int(client.default_query_job_config.job_timeout_ms) == 65_200
    assert client.default_query_job_config.labels == {"team": "dq"}


def test_a_running_query_is_cancelled_by_the_job_id_it_was_given():
    client = FakeClient()
    connection = connection_with(client)
    cursor = RecordingCursor()

    connection._start_running_query(cursor, "SELECT 1")
    [(sql, job_id)] = cursor.calls

    assert sql == "SELECT 1" and job_id.startswith("soda_")
    assert connection.cancel_running_query() is True
    assert client.cancelled == [(job_id, "EU")]
    connection._end_running_query(cursor)
    assert connection.cancel_running_query() is False
