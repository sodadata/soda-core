from datetime import date

import pytest
from soda_core.common.dataset_identifier import DatasetIdentifier
from soda_core.common.metadata_types import DbSchemaDataSourceNamespace, SqlDataType
from soda_core.common.sql_ast import (
    COUNT,
    CREATE_INDEX_IF_NOT_EXISTS,
    CREATE_SCHEMA_IF_NOT_EXISTS,
    CREATE_TABLE_COLUMN,
    LENGTH,
    LIMIT,
    STAR,
)
from soda_core.common.sql_dialect import COLUMN, FROM, RANDOM, REGEX_LIKE, SELECT
from soda_core.common.statements.metadata_tables_query import MetadataTablesQuery
from soda_sqlserver.common.data_sources.sqlserver_data_source import SqlServerSqlDialect
from soda_sqlserver.test_helpers.sqlserver_data_source_test_helper import SqlServerDataSourceTestHelper


def test_random():
    sql_dialect: SqlServerSqlDialect = SqlServerSqlDialect()
    sql = sql_dialect.build_select_sql([SELECT(RANDOM()), FROM("a")])
    assert sql == "SELECT ABS(CAST(CHECKSUM(NEWID()) AS FLOAT)) / 2147483648.0\nFROM [a];"


def test_literal_date_pads_year_to_four_digits():
    """C strftime("%Y") drops leading zeros for years < 1000 on glibc; the CAST
    string must always carry a 4-digit, zero-padded year."""
    assert SqlServerSqlDialect().literal(date(200, 12, 17)) == "CAST('0200-12-17' AS DATE)"


def test_length_counts_trailing_spaces():
    # T-SQL LEN excludes trailing spaces ('abc   ' measures 3), so length
    # checks can false-pass; REPLACE makes LEN count them, CHAR padding too.
    assert SqlServerSqlDialect().build_expression_sql(LENGTH(COLUMN("c"))) == "LEN(REPLACE([c], ' ', '_'))"


def test_count_renders_as_count_big():
    # T-SQL COUNT returns INT and overflows above 2.1B rows; the dialect must emit COUNT_BIG.
    assert SqlServerSqlDialect().build_expression_sql(COUNT(STAR())) == "COUNT_BIG(*)"


# ---------------------------------------------------------------------------
# Datetime precision clamp — SQL Server's datetime2/time/datetimeoffset cap at 7.
# Cross-source flows from sources with higher native precision (e.g. Snowflake's
# TIMESTAMP_NTZ defaults to 9) used to emit e.g. `datetime2(9)` and fail CREATE
# TABLE; the dialect override clamps anything > 7 down to 7.
# ---------------------------------------------------------------------------


def test_datetime2_precision_above_max_clamped_to_7():
    dialect = SqlServerSqlDialect()
    column = CREATE_TABLE_COLUMN(name="ts", type=SqlDataType(name="datetime2", datetime_precision=9))
    assert dialect._build_create_table_column_type(column) == "datetime2(7)"


def test_datetimeoffset_precision_above_max_clamped_to_7():
    dialect = SqlServerSqlDialect()
    column = CREATE_TABLE_COLUMN(name="ts", type=SqlDataType(name="datetimeoffset", datetime_precision=9))
    assert dialect._build_create_table_column_type(column) == "datetimeoffset(7)"


def test_time_precision_above_max_clamped_to_7():
    dialect = SqlServerSqlDialect()
    column = CREATE_TABLE_COLUMN(name="t", type=SqlDataType(name="time", datetime_precision=9))
    assert dialect._build_create_table_column_type(column) == "time(7)"


def test_datetime2_precision_at_or_below_max_passes_through():
    """Precision ≤ 7 must be preserved verbatim — the clamp is upper-bound only."""
    dialect = SqlServerSqlDialect()
    column = CREATE_TABLE_COLUMN(name="ts", type=SqlDataType(name="datetime2", datetime_precision=4))
    assert dialect._build_create_table_column_type(column) == "datetime2(4)"


def test_datetime2_precision_exactly_max_is_no_op():
    dialect = SqlServerSqlDialect()
    column = CREATE_TABLE_COLUMN(name="ts", type=SqlDataType(name="datetime2", datetime_precision=7))
    assert dialect._build_create_table_column_type(column) == "datetime2(7)"


def test_clamp_skips_non_datetime_types():
    """Only datetime2 / datetimeoffset / time are clamped; an int column with
    a stray datetime_precision must not have it inserted into the DDL."""
    dialect = SqlServerSqlDialect()
    column = CREATE_TABLE_COLUMN(name="age", type=SqlDataType(name="int", datetime_precision=9))
    # The base strip pass zeroes datetime_precision on non-datetime types before render.
    assert dialect._build_create_table_column_type(column) == "int"


# ---------------------------------------------------------------------------
# TIME_DELTA / ADD_INTERVAL — MM time-bucket nodes.
# DATEDIFF counts crossed boundaries of the given unit, so the dialect
# computes in SECONDS and divides by the seconds-per-interval; add-interval
# is DATEADD.
# ---------------------------------------------------------------------------


def test_time_delta_renders_datediff_seconds_form():
    from datetime import datetime

    from soda_core.common.sql_ast import LITERAL, TIME_DELTA, SqlExpressionStr

    sql = SqlServerSqlDialect().build_expression_sql(
        TIME_DELTA(LITERAL(datetime(2020, 6, 20)), SqlExpressionStr("[ts]"), "days", 1)
    )
    assert sql == "(DATEDIFF(second, '2020-06-20T00:00:00.000', ([ts])) / 86400)"


def test_time_delta_datediff_count_2_hours():
    from datetime import datetime

    from soda_core.common.sql_ast import LITERAL, TIME_DELTA, SqlExpressionStr

    sql = SqlServerSqlDialect().build_expression_sql(
        TIME_DELTA(LITERAL(datetime(2020, 6, 20)), SqlExpressionStr("[ts]"), "hours", 2)
    )
    assert sql == "(DATEDIFF(second, '2020-06-20T00:00:00.000', ([ts])) / 7200)"


def test_add_interval_renders_dateadd_singular_unit():
    from datetime import datetime

    from soda_core.common.sql_ast import ADD_INTERVAL, LITERAL, SqlExpressionStr

    sql = SqlServerSqlDialect().build_expression_sql(
        ADD_INTERVAL(LITERAL(datetime(2020, 6, 20)), "days", SqlExpressionStr("(soda_partition__ + 1) * 1"))
    )
    assert sql == "DATEADD(DAY, ((soda_partition__ + 1) * 1), '2020-06-20T00:00:00.000')"


def test_add_interval_weeks_unit_name():
    from datetime import datetime

    from soda_core.common.sql_ast import ADD_INTERVAL, LITERAL, SqlExpressionStr

    sql = SqlServerSqlDialect().build_expression_sql(
        ADD_INTERVAL(LITERAL(datetime(2020, 6, 20)), "weeks", SqlExpressionStr("(soda_partition__ + 1) * 1"))
    )
    assert sql == "DATEADD(WEEK, ((soda_partition__ + 1) * 1), '2020-06-20T00:00:00.000')"


# ---------------------------------------------------------------------------
# PERCENTILE_WITHIN_GROUP — T-SQL PERCENTILE_DISC is window-only; the
# aggregate form is APPROX_PERCENTILE_DISC.
# ---------------------------------------------------------------------------


def test_percentile_within_group_renders_approx_percentile_disc():
    from soda_core.common.sql_ast import COLUMN, PERCENTILE_WITHIN_GROUP

    sql = SqlServerSqlDialect().build_expression_sql(PERCENTILE_WITHIN_GROUP(COLUMN("c"), 0.25))
    assert sql == "APPROX_PERCENTILE_DISC(0.25) WITHIN GROUP (ORDER BY [c])"


def test_supports_percentile_within_group_defaults_true_without_server_facts():
    assert SqlServerSqlDialect().supports_percentile_within_group() is True


def _dialect_with_server_facts(server_major_version, engine_edition) -> SqlServerSqlDialect:
    dialect = SqlServerSqlDialect()
    dialect.server_major_version = server_major_version
    dialect.engine_edition = engine_edition
    return dialect


def test_supports_percentile_within_group_derived_from_server_facts():
    f = lambda major, edition: _dialect_with_server_facts(major, edition).supports_percentile_within_group()
    assert f(16, 3) is True  # SQL Server 2022, Enterprise (on-prem)
    assert f(17, 2) is True  # future major, Standard
    assert f(15, 3) is False  # SQL Server 2019 — no aggregate APPROX_PERCENTILE_DISC
    assert f(12, 5) is True  # Azure SQL Database (reports legacy major 12)
    assert f(12, 8) is True  # Azure SQL Managed Instance
    assert f(15, 4) is False  # SQL Server 2019 Express
    assert f(None, 3) is False  # version detection failed; on-prem edition proves nothing
    assert f(None, None) is True  # no facts at all — indistinguishable from offline, assume newest


def test_parse_server_major_version():
    from soda_sqlserver.common.data_sources.sqlserver_data_source_connection import SqlServerDataSourceConnection

    parse = SqlServerDataSourceConnection._parse_server_major_version
    assert parse("15.00.4123") == 15
    assert parse("12.00.2000") == 12
    assert parse("garbage") is None
    assert parse("") is None
    assert parse(None) is None


# ---------------------------------------------------------------------------
# literal_timestamp_typed — T-SQL has no TIMESTAMP '...' literal (TIMESTAMP is
# the deprecated rowversion type); CAST(... AS DATETIME2) is the typed form.
# ---------------------------------------------------------------------------


def test_literal_timestamp_typed_casts_to_datetime2():
    from datetime import datetime

    sql = SqlServerSqlDialect().literal_timestamp_typed(datetime(2020, 6, 20, 1, 2, 3))
    assert sql == "CAST('2020-06-20 01:02:03' AS DATETIME2)"


def test_literal_timestamp_typed_truncates_sub_seconds():
    from datetime import datetime

    sql = SqlServerSqlDialect().literal_timestamp_typed(datetime(2020, 6, 20, 1, 2, 3, 999999))
    assert sql == "CAST('2020-06-20 01:02:03' AS DATETIME2)"


def test_literal_timestamp_typed_normalizes_tz_aware_to_utc():
    # A tz-aware non-UTC datetime must render its UTC wall-clock, not local time
    # with the zone silently dropped.
    from datetime import datetime, timedelta, timezone

    plus_two = timezone(timedelta(hours=2))
    sql = SqlServerSqlDialect().literal_timestamp_typed(datetime(2020, 6, 20, 3, 2, 3, tzinfo=plus_two))
    assert sql == "CAST('2020-06-20 01:02:03' AS DATETIME2)"


# ---------------------------------------------------------------------------
# Sample-stat aggregates — T-SQL names them STDEV/VAR (STDDEV_SAMP/VAR_SAMP
# are not recognized functions).
# ---------------------------------------------------------------------------


def test_stddev_samp_renders_stdev():
    from soda_core.common.sql_ast import COLUMN, STDDEV_SAMP

    assert SqlServerSqlDialect().build_expression_sql(STDDEV_SAMP(COLUMN("c"))) == "STDEV([c])"


def test_var_samp_renders_var():
    from soda_core.common.sql_ast import COLUMN, VAR_SAMP

    assert SqlServerSqlDialect().build_expression_sql(VAR_SAMP(COLUMN("c"))) == "VAR([c])"


# ---------------------------------------------------------------------------
# Paginated select — statement-level DISTINCT.
# T-SQL grammar is `SELECT [ALL | DISTINCT] [TOP n] <fields>`, so DISTINCT must
# precede TOP when both are rendered.
# ---------------------------------------------------------------------------


def _customers() -> DatasetIdentifier:
    return DatasetIdentifier(data_source_name="ds", prefixes=["soda_db", "dbo"], dataset_name="CUSTOMERS")


def test_select_all_paginated_sql_is_not_distinct_by_default():
    assert SqlServerSqlDialect().select_all_paginated_sql(
        dataset_identifier=_customers(),
        columns=["id", "name"],
        filter="country = 'BE'",
        order_by=["id"],
        limit=10,
        offset=20,
    ) == (
        "SELECT [id],\n"
        "       [name]\n"
        "FROM [soda_db].[dbo].[CUSTOMERS]\n"
        "WHERE (country = 'BE')\n"
        "ORDER BY [id] ASC\n"
        "OFFSET 20 ROWS\n"
        "FETCH NEXT 10 ROWS ONLY;"
    )


def test_select_all_paginated_sql_distinct():
    assert SqlServerSqlDialect().select_all_paginated_sql(
        dataset_identifier=_customers(),
        columns=["id", "name"],
        filter="country = 'BE'",
        order_by=["id"],
        limit=10,
        offset=20,
        distinct=True,
    ) == (
        "SELECT DISTINCT [id],\n"
        "       [name]\n"
        "FROM [soda_db].[dbo].[CUSTOMERS]\n"
        "WHERE (country = 'BE')\n"
        "ORDER BY [id] ASC\n"
        "OFFSET 20 ROWS\n"
        "FETCH NEXT 10 ROWS ONLY;"
    )


def test_select_top_is_rendered_after_distinct():
    """A LIMIT without OFFSET renders as TOP n; it must land after DISTINCT, not before."""
    sql = SqlServerSqlDialect().build_select_sql([SELECT(["id"], distinct=True), FROM("customers"), LIMIT(3)])
    assert sql == ("SELECT DISTINCT TOP 3 [id]\n" "FROM [customers];")


def test_select_top_without_distinct_is_unchanged():
    sql = SqlServerSqlDialect().build_select_sql([SELECT(["id"]), FROM("customers"), LIMIT(3)])
    assert sql == ("SELECT TOP 3 [id]\n" "FROM [customers];")


# ---------------------------------------------------------------------------
# select_all_paginated_sql — SQL Server uses OFFSET/FETCH + the base
# _order_by_key case-fold seam (previously unexercised here). Pin default-off
# (unchanged SQL) and the LOWER() normalize-on path for a flagged key column,
# then both features at once.
# ---------------------------------------------------------------------------


def _paginated(order_by, normalize_key_columns=frozenset(), distinct=False):
    from soda_core.common.dataset_identifier import DatasetIdentifier

    return SqlServerSqlDialect().select_all_paginated_sql(
        dataset_identifier=DatasetIdentifier(data_source_name="ds", prefixes=["s"], dataset_name="t"),
        columns=["code", "label"],
        filter=None,
        order_by=order_by,
        limit=10,
        offset=20,
        normalize_key_columns=normalize_key_columns,
        distinct=distinct,
    )


def test_paginated_sql_default_off_leaves_order_by_untouched():
    assert "LOWER" not in _paginated(order_by=["code"]).upper()


def test_paginated_sql_normalizes_only_the_flagged_key_column():
    sql = _paginated(order_by=["code", "label"], normalize_key_columns=frozenset({"code"}))
    # LOWER fold + raw tiebreaker so OFFSET/FETCH paging is deterministic; "label" stays raw.
    assert "LOWER([code]) ASC, [code] ASC" in sql
    assert sql.upper().count("LOWER(") == 1


def test_paginated_sql_distinct_only_stays_flat():
    """DISTINCT alone orders by the projected raw columns, which T-SQL accepts on a distinct
    select — no CTE needed."""
    sql = _paginated(order_by=["code"], distinct=True)
    assert sql == (
        "SELECT DISTINCT [code],\n"
        "       [label]\n"
        "FROM [s].[t]\n"
        "ORDER BY [code] ASC\n"
        "OFFSET 20 ROWS\n"
        "FETCH NEXT 10 ROWS ONLY;"
    )


def test_paginated_sql_distinct_with_normalized_key_dedups_in_a_cte():
    """T-SQL rejects `SELECT DISTINCT ... ORDER BY LOWER([code])` ("ORDER BY items must appear in
    the select list if SELECT DISTINCT is specified"), and LOWER([code]) must not be projected —
    callers read the page positionally. De-duplicate in a CTE, then order/paginate that."""
    sql = _paginated(order_by=["code"], normalize_key_columns=frozenset({"code"}), distinct=True)
    assert sql == (
        "WITH \n"
        "[_soda_distinct_page] AS (\n"
        "SELECT DISTINCT [code],\n"
        "       [label]\n"
        "FROM [s].[t]\n"
        ")\n"
        "SELECT [code],\n"
        "       [label]\n"
        "FROM [_soda_distinct_page]\n"
        "ORDER BY LOWER([code]) ASC, [code] ASC\n"
        "OFFSET 20 ROWS\n"
        "FETCH NEXT 10 ROWS ONLY;"
    )


def test_paginated_sql_distinct_rejects_an_unprojected_order_by_column():
    with pytest.raises(ValueError, match=r"can only order by projected columns"):
        _paginated(order_by=["other"], distinct=True)


def test_regex_like_rewrites_and_escapes_the_pattern():
    """sqlserver is the one dialect whose matcher is not a regex engine.

    PATINDEX takes a LIKE-style pattern, so the text is rewritten (`a-z` expanded,
    wrapped in `%…%`) before being escaped as a literal. The rewrite happens in
    _rewrite_regex_pattern so the escaping in the base builder still applies -- an
    apostrophe in a user pattern used to break the query outright. See SCS-1413.
    """
    sql_dialect = SqlServerSqlDialect()
    assert sql_dialect.build_expression_sql(REGEX_LIKE(COLUMN("c"), "^it's$")) == (
        "PATINDEX ('%^it''s$%', [c] COLLATE SQL_Latin1_General_Cp1_CS_AS) > 0"
    )
    assert sql_dialect.build_expression_sql(REGEX_LIKE(COLUMN("c"), "^[a-z]+$")) == (
        "PATINDEX ('%^[abcdefghijklmnopqrstuvwxyz]+$%', [c] COLLATE SQL_Latin1_General_Cp1_CS_AS) > 0"
    )


def test_select_all_paginated_sql_renders_offset_before_fetch():
    """The T-SQL page order is owned by OFFSET_BEFORE_LIMIT (rendered by the base
    _build_pagination_lines), not by any statement-list order — there is no
    build_select_sql copy anymore, and the base composition must keep rendering the
    exact same page."""
    sql = SqlServerSqlDialect().select_all_paginated_sql(
        dataset_identifier=DatasetIdentifier(data_source_name="ds", prefixes=["dbo"], dataset_name="orders"),
        columns=["id", "name"],
        filter=None,
        order_by=["id"],
        limit=100,
        offset=200,
    )

    assert sql.endswith("\nOFFSET 200 ROWS\nFETCH NEXT 100 ROWS ONLY;")
    assert "OFFSET 200 ROWS\nFETCH NEXT 100 ROWS ONLY" in sql


def test_pagination_statements_render_in_tsql_order_through_build_select_sql():
    sql_dialect = SqlServerSqlDialect()

    elements = sql_dialect.pagination_statements(limit=100, offset=200)

    assert sql_dialect.build_select_sql(elements, add_semicolon=False) == "OFFSET 200 ROWS\nFETCH NEXT 100 ROWS ONLY"


def test_pagination_clause_sql_renders_in_tsql_order():
    clause = SqlServerSqlDialect().pagination_clause_sql(order_by=["id"], limit=100, offset=200)

    assert clause == "ORDER BY [id] ASC\nOFFSET 200 ROWS\nFETCH NEXT 100 ROWS ONLY"


def test_get_large_numeric_cast_type_name_is_float():
    assert SqlServerSqlDialect().get_large_numeric_cast_type_name() == "float"


_SALES = DbSchemaDataSourceNamespace(database="soda_db", schema="sales")


def test_tables_metadata_query_uses_uppercase_information_schema_names():
    dialect = SqlServerSqlDialect()
    query = MetadataTablesQuery(sql_dialect=dialect, data_source_connection=None)
    sql = dialect.build_select_sql(query.build_sql_statement(database_name="soda_db", schema_name="sales"))
    assert "FROM [soda_db].[INFORMATION_SCHEMA].[TABLES]" in sql
    assert "LOWER([TABLE_SCHEMA]) = 'sales'" in sql


def test_columns_metadata_query_uses_uppercase_information_schema_names():
    sql = SqlServerSqlDialect().build_columns_metadata_query_str(table_namespace=_SALES, table_name="customers")
    assert "FROM [soda_db].[INFORMATION_SCHEMA].[COLUMNS]" in sql
    assert "[TABLE_NAME] = 'customers'" in sql


def test_schemas_metadata_query_uses_uppercase_information_schema_names():
    sql = SqlServerSqlDialect().build_schemas_metadata_query_str(table_namespace=_SALES, filter_on_schema_name="sales")
    assert "FROM [soda_db].[INFORMATION_SCHEMA].[SCHEMATA]" in sql
    assert "[SCHEMA_NAME] = 'sales'" in sql


def test_primary_keys_metadata_query_uses_uppercase_information_schema_names():
    data_source_impl = SqlServerDataSourceTestHelper("unit_test").data_source_impl
    query = data_source_impl.create_metadata_primary_keys_query()
    sql = data_source_impl.sql_dialect.build_select_sql(
        query.build_sql_statement(table_namespace=_SALES, table_names=["customers"])
    )
    assert "FROM [soda_db].[INFORMATION_SCHEMA].[TABLE_CONSTRAINTS]" in sql
    assert "JOIN [soda_db].[INFORMATION_SCHEMA].[KEY_COLUMN_USAGE]" in sql
    assert "[constraints].[CONSTRAINT_TYPE] = 'PRIMARY KEY'" in sql


def test_sys_catalog_views_stay_lowercase():
    dialect = SqlServerSqlDialect()
    for sql in [
        dialect.create_schema_if_not_exists_sql(["soda_db", "sales"]),
        dialect.build_create_schema_sql(CREATE_SCHEMA_IF_NOT_EXISTS(prefixes=["soda_db", "sales"])),
        dialect.build_create_schema_sql(CREATE_SCHEMA_IF_NOT_EXISTS(prefixes=["", "sales"])),
        dialect.build_create_index_sql(CREATE_INDEX_IF_NOT_EXISTS("i", "[soda_db].[sales].[customers]", ["id"])),
        dialect.build_create_index_sql(CREATE_INDEX_IF_NOT_EXISTS("i", "[sales].[customers]", ["id"])),
    ]:
        assert "sys." in sql, sql
        assert "SYS." not in sql, sql
