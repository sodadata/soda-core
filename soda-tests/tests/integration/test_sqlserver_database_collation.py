import pytest
from helpers.data_source_test_helper import DataSourceTestHelper
from helpers.test_fixtures import test_datasource


@pytest.mark.nightly_only
@pytest.mark.skipif(test_datasource != "sqlserver", reason="Creates SQL Server databases with a given collation.")
@pytest.mark.parametrize("collation", ["Latin1_General_BIN2", "Latin1_General_CS_AS", "Turkish_CI_AS"])
def test_metadata_queries_on_a_database_with_collation(data_source_test_helper: DataSourceTestHelper, collation: str):
    data_source_impl = data_source_test_helper.data_source_impl
    database_name = f"soda_collation_{collation.lower()}"
    drop_database_sql = (
        f"IF DB_ID(N'{database_name}') IS NOT NULL BEGIN "
        f"ALTER DATABASE [{database_name}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE [{database_name}]; END"
    )
    model = data_source_impl.data_source_model
    collation_data_source_impl = type(data_source_impl)(
        data_source_model=model.model_copy(
            update={"connection_properties": model.connection_properties.model_copy(update={"database": database_name})}
        )
    )
    server_connection = data_source_impl.create_additional_connection()
    # CREATE, ALTER and DROP DATABASE refuse to run in the transaction a connection of the adapter keeps open.
    server_connection.connection.autocommit = True
    try:
        server_connection.execute_update(drop_database_sql)
        server_connection.execute_update(f"CREATE DATABASE [{database_name}] COLLATE {collation}")
        # No uppercase I in schema or table: Turkish LOWER() folds it to a dotless i, so filters miss it (DATENG-98).
        collation_data_source_impl.execute_update("CREATE SCHEMA [Sales]")
        collation_data_source_impl.execute_update(
            "CREATE TABLE [Sales].[Customers] ([Region] char(3) NOT NULL, [CustomerId] nvarchar(10) NOT NULL, "
            "[Name] nvarchar(35) NULL, PRIMARY KEY ([Region], [CustomerId]))"
        )
        prefixes = [database_name, "Sales"]

        for discovery_prefixes in ([], prefixes):
            discovered = collation_data_source_impl.discover_qualified_objects(prefixes=discovery_prefixes)
            names = [(name.schema_name, name.get_object_name()) for name in discovered]
            assert ("Sales", "Customers") in names, discovery_prefixes
        columns = collation_data_source_impl.get_columns_metadata(dataset_prefixes=prefixes, dataset_name="Customers")
        assert [column.column_name for column in columns] == ["Region", "CustomerId", "Name"]
        assert collation_data_source_impl.test_schema_exists(prefixes)
        assert collation_data_source_impl.get_primary_keys(dataset_prefixes=prefixes, dataset_names=["Customers"]) == {
            "Customers": ["Region", "CustomerId"]
        }
    finally:
        collation_data_source_impl.close_connection()
        server_connection.execute_update(drop_database_sql)
        server_connection.close_connection()
