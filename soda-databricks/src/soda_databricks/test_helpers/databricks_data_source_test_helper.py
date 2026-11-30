from __future__ import annotations

import os

from helpers.data_source_test_helper import DataSourceTestHelper
from soda_core.common.sql_dialect import SqlDialect
from soda_databricks.common.data_sources.databricks_data_source import DatabricksHiveSqlDialect, DatabricksSqlDialect


class DatabricksDataSourceTestHelper(DataSourceTestHelper):
    @classmethod
    def create_sql_dialects(cls) -> list[SqlDialect]:
        return [DatabricksSqlDialect(), DatabricksHiveSqlDialect()]

    def _create_database_name(self) -> str | None:
        return os.getenv("DATABRICKS_CATALOG", "unity_catalog")

    def _create_data_source_yaml_str(self) -> str:
        """
        Called in _create_data_source_impl to initialized self.data_source_impl
        self.database_name and self.schema_name are available if appropriate for the data source type

        Telemetry is off. With it on, the Databricks connector calls Databricks in the background to
        fetch a feature flag and to send telemetry. When Databricks rate limits those calls, the connector
        logs an error on its own logger, and tests that fail on any logged error fail at random.
        """
        return f"""
            type: databricks
            name: {self.name}
            connection:
                host: {os.getenv("DATABRICKS_HOST")}
                http_path: {os.getenv("DATABRICKS_HTTP_PATH")}
                access_token: {os.getenv("DATABRICKS_TOKEN")}
                catalog: {os.getenv("DATABRICKS_CATALOG", "unity_catalog")}
                enable_telemetry: false
        """
