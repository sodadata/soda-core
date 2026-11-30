import logging
from typing import Callable, Optional

from soda_core.common.data_source_connection import DataSourceConnection
from soda_core.common.data_source_impl import DataSourceImpl
from soda_core.common.dataset_identifier import DatasetIdentifier
from soda_core.common.logging_constants import soda_logger
from soda_core.common.sql_ast import COLUMN, CREATE_TABLE, CREATE_TABLE_IF_NOT_EXISTS, INSERT_INTO, VALUES, VALUES_ROW
from soda_core.common.sql_dialect import SqlDialect
from soda_sqlserver.common.data_sources.sqlserver_data_source import SqlServerDataSourceImpl, SqlServerSqlDialect
from soda_synapse.common.data_sources.synapse_data_source_connection import SynapseDataSource as SynapseDataSourceModel
from soda_synapse.common.data_sources.synapse_data_source_connection import SynapseDataSourceConnection

logger: logging.Logger = soda_logger


class SynapseDataSourceImpl(SqlServerDataSourceImpl, model_class=SynapseDataSourceModel):
    def __init__(self, data_source_model: SynapseDataSourceModel, connection: Optional[DataSourceConnection] = None):
        super().__init__(data_source_model=data_source_model, connection=connection)
        # Column lists resolved for the paginator, keyed by (prefixes, table name), so a paginated scan
        # asks information_schema.columns once per table rather than once per page.
        self._column_names_cache: dict[tuple[tuple[str, ...], str], list[str]] = {}

    def _create_sql_dialect(self) -> SqlDialect:
        # Inject a column-name resolver so the ROW_NUMBER paginator can fall back to the
        # table's column list when the caller didn't supply an explicit `columns`. The
        # callable pattern (as used by Athena's `get_table_storage_location`) keeps the
        # dialect decoupled from `DataSourceImpl` per PR #2600.
        return SynapseSqlDialect(get_column_names=self._get_column_names_for_pagination)

    create_metadata_primary_keys_query = DataSourceImpl.create_metadata_primary_keys_query

    def _get_column_names_for_pagination(self, dataset_prefixes: list[str], dataset_name: str) -> list[str]:
        cache_key = (tuple(dataset_prefixes), dataset_name)
        column_names = self._column_names_cache.get(cache_key)
        if column_names is None:
            column_names = [
                cm.column_name
                for cm in self.get_columns_metadata(dataset_prefixes=dataset_prefixes, dataset_name=dataset_name)
            ]
            self._column_names_cache[cache_key] = column_names
        return column_names

    def clear_column_names_cache(self) -> None:
        """Forget every resolved column list, so the next paginated query asks the warehouse again.

        A scan builds a fresh impl, so it never needs this. The test helpers do: their impl lives for a
        whole pytest session, and a column list cached by one test would let the next test skip the
        metadata query its snapshot recorded.
        """
        self._column_names_cache.clear()

    def _create_data_source_connection(self) -> DataSourceConnection:
        return SynapseDataSourceConnection(
            name=self.data_source_model.name, connection_properties=self.data_source_model.connection_properties
        )


class SynapseSqlDialect(SqlServerSqlDialect, sqlglot_dialect="tsql"):
    def __init__(self, get_column_names: Optional[Callable[[list[str], str], list[str]]] = None):
        super().__init__()
        # Optional callable that resolves a table's column names from `(prefixes, name)`. Used
        # by `select_all_paginated_sql` when the caller didn't supply an explicit `columns`.
        # Mirrors Athena's `get_table_storage_location` injection pattern from PR #2600 — the
        # dialect stays decoupled from `DataSourceImpl` and just has a function it can call.
        # Optional so the dialect can still be constructed in tests / contexts that don't
        # paginate or always pass explicit columns. The resolver owns any caching; the dialect
        # keeps no state.
        self._get_column_names: Optional[Callable[[list[str], str], list[str]]] = get_column_names

    def supports_primary_keys(self) -> bool:
        # Synapse dedicated SQL pools store primary keys as non-enforced NONCLUSTERED
        # constraints, reported through the standard information_schema constraint views.
        return True

    # The uppercase INFORMATION_SCHEMA names are verified for SQL Server only, so Synapse keeps the base spelling.
    schema_information_schema = SqlDialect.schema_information_schema
    table_tables = SqlDialect.table_tables
    table_columns = SqlDialect.table_columns
    table_schemata = SqlDialect.table_schemata

    def _build_create_table_primary_key(self, create_table: CREATE_TABLE | CREATE_TABLE_IF_NOT_EXISTS) -> Optional[str]:
        # Synapse only accepts a primary key declared as NONCLUSTERED ... NOT ENFORCED.
        primary_key_column_names = getattr(create_table, "primary_key_column_names", None)
        if not primary_key_column_names:
            return None
        quoted_columns: str = ", ".join(
            self._quote_column_for_create_table(column_name) for column_name in primary_key_column_names
        )
        return f"\tPRIMARY KEY NONCLUSTERED ({quoted_columns}) NOT ENFORCED"

    def build_create_table_sql(
        self, create_table: CREATE_TABLE | CREATE_TABLE_IF_NOT_EXISTS, add_semicolon: bool = True
    ) -> str:
        # This override reimplements the base builder (for the HEAP option below), so apply the
        # base's NOT NULL-on-primary-key handling explicitly (a NOT ENFORCED key still requires it).
        create_table = self._create_table_with_primary_key_columns_not_null(create_table)
        create_table_sql = self._build_create_table_statement_sql(create_table)
        column_clauses: list[str] = [self._build_create_table_column(column) for column in create_table.columns]
        primary_key_clause: Optional[str] = self._build_create_table_primary_key(create_table)
        if primary_key_clause is not None:
            column_clauses.append(primary_key_clause)
        create_table_sql = create_table_sql + "(\n" + ",\n".join(column_clauses) + "\n)"
        # Synapse uses clustered columnstore indexes by default, which don't support varchar(MAX).
        # Use HEAP to create a heap table instead.
        create_table_sql = create_table_sql + "\nWITH (HEAP)"
        return create_table_sql + (";" if add_semicolon else "")

    def sql_expr_timestamp_truncate_day(self, timestamp_literal: str) -> str:
        return f"DATETIMEFROMPARTS((datepart(YEAR, {timestamp_literal})), (datepart(MONTH, {timestamp_literal})), (datepart(DAY, {timestamp_literal})), 0, 0, 0, 0)"

    def supports_percentile_within_group(self) -> bool:
        """Synapse dedicated SQL pools have no percentile aggregate: T-SQL
        PERCENTILE_DISC is window-only and APPROX_PERCENTILE_DISC's applies-to
        list excludes Synapse (https://learn.microsoft.com/en-us/sql/t-sql/
        functions/approx-percentile-disc-transact-sql). Consumers skip the
        Q1/median/Q3 metrics."""
        return False

    def _build_insert_into_values_sql(self, insert_into: INSERT_INTO) -> str:
        values_sql: str = "\n" + "\nUNION ALL ".join(
            [self._build_insert_into_values_row_sql(value) for value in insert_into.values]
        )
        return values_sql

    def _build_insert_into_values_row_sql(self, values: VALUES_ROW) -> str:
        values_sql: str = "SELECT " + ", ".join([self.literal(value) for value in values.values])
        return values_sql

    def build_cte_values_sql(self, values: VALUES, alias_columns: list[COLUMN] | None) -> str:
        return "\nUNION ALL\n".join(["SELECT " + self.build_expression_sql(value) for value in values.values])

    def _quote_identifier_safe(self, identifier: str) -> str:
        """T-SQL-safe identifier quoting that escapes closing brackets.

        `quote_default` (inherited from SqlServerSqlDialect) wraps in `[...]` without escaping
        any `]` characters embedded in the identifier — fine in practice for trusted
        identifiers, but allows SQL injection if the identifier is not pre-validated. The
        Synapse paginator below interpolates column names directly into a hand-built SQL
        string (rather than going through the AST), so it must defend against this. The T-SQL
        rule for bracket-quoted identifiers is to double any embedded `]`.
        """
        return f"[{identifier.replace(']', ']]')}]"

    def pagination_statements(self, limit: int, offset: int) -> Optional[list]:
        """Synapse dedicated pools have no trailing pagination clause — no OFFSET/FETCH, no
        LIMIT — which is why ``select_all_paginated_sql`` below wraps the query in a
        ROW_NUMBER() CTE instead. ``None`` declares that: a caller that needs to APPEND a
        pagination clause to SQL it does not control (soda-reconciliation's
        ``{{pagination}}`` marker) reads it as "this dialect cannot serve that". Do not
        inherit SQL Server's ``[LIMIT, OFFSET]`` here — rendered through the inherited
        ``build_select_sql`` those produce a perfectly plausible OFFSET/FETCH clause that
        this engine rejects at run time."""
        return None

    def select_all_paginated_sql(
        self,
        dataset_identifier: DatasetIdentifier,
        columns: list[str],
        filter: Optional[str],
        order_by: list[str],
        limit: int,
        offset: int,
        normalize_key_columns: frozenset[str] = frozenset(),
        distinct: bool = False,
    ) -> str:
        """Unlike the base dialect, `columns` and `order_by` here are plain column NAMES only
        (`list[str]`, not `SqlColumnTerm`): this paginator hand-builds raw SQL and pushes every
        one of them through `_quote_identifier_safe`, which only makes sense for an identifier.
        A caller-built expression term would be quoted as if it were a column name. That is the
        same reason Synapse cannot serve per-side queries or column expressions.
        """
        # Synapse Dedicated SQL Pool does not support OFFSET ... FETCH NEXT, so we paginate via
        # ROW_NUMBER(). The earlier implementation joined `t.<key> = p.<key>` to drop the rn
        # column from the result set, but `NULL = NULL` is false and duplicate keys amplify
        # rows past the page size — both diverge from native OFFSET/LIMIT semantics on other
        # data sources and break the rows_diff merge join. Instead we compute rn inside an
        # inner CTE alongside the requested columns and select only those columns from the
        # outer SELECT, so rn never leaks and no JOIN is needed.
        #
        # We need an explicit column list to project rn out. When the caller doesn't supply
        # one (e.g. rows_diff with no `source_columns`/`target_columns` in YAML), the dialect
        # falls back to the injected `get_column_names` callable. Other dialects don't need
        # this because they paginate with native OFFSET/LIMIT and `SELECT *` works fine.
        if not columns:
            assert self._get_column_names is not None, (
                "SynapseSqlDialect needs `get_column_names` to be supplied at construction "
                "(via `SynapseDataSourceImpl._create_sql_dialect`) or an explicit `columns` list."
            )
            columns = self._get_column_names(dataset_identifier.prefixes, dataset_identifier.dataset_name)
        qualified_table = self.build_fully_qualified_sql_name(dataset_identifier)
        # Use the safe quoter so column / order-by identifiers can't break out of `[...]`.
        quoted_columns = [self._quote_identifier_safe(c) for c in columns]
        columns_csv = ", ".join(quoted_columns)

        # An empty `order_by` is allowed by the base `SqlDialect.select_all_paginated_sql`
        # contract — produce a deterministic-enough fallback that T-SQL accepts inside the
        # OVER(...) clause. `(SELECT NULL)` is the standard idiom for "any order".
        # Reconciliation may ask for case-insensitive ordering on specific key columns
        # (default-off empty set → unchanged). Wrap only those in the dialect's fold.
        def _order_by_term(column: str) -> str:
            quoted = self._quote_identifier_safe(column)
            if column in normalize_key_columns:
                # Case-fold, then the raw column as a deterministic tiebreaker (mirrors base
                # `_order_by_key`): the ROW_NUMBER window's order must be total, or tied
                # case-colliding keys get non-deterministic row numbers across the per-page query
                # re-executions, silently skipping/duplicating rows.
                # Fold the SAFE-quoted identifier rather than the AST hook: this paginator builds
                # raw SQL, and the AST's `COLUMN` node renders via the inherited `quote_default`
                # (`[id]`, no `]` escaping). `_quote_identifier_safe` escapes embedded `]`, so
                # LOWER() must wrap it to keep the same injection defense as the tiebreaker.
                folded = f"LOWER({quoted})"
                return f"{folded} ASC, {quoted} ASC"
            return f"{quoted} ASC"

        order_by_csv = ", ".join(_order_by_term(c) for c in order_by) if order_by else "(SELECT NULL)"
        where_sql = f"WHERE {filter}" if filter else ""
        # Use a `__soda_`-prefixed alias so we don't collide with a real column named `rn`
        # (possible when `columns` was resolved from the table's metadata).
        rn_alias = "__soda_rn"

        # A de-duplicated page only differs by WHERE the rows come from: DISTINCT has to be
        # applied *before* ROW_NUMBER (the window makes every row unique, so a DISTINCT beside
        # it is a no-op) and it can't go on the outer SELECT either, because T-SQL rejects
        # `SELECT DISTINCT ... ORDER BY <rn>` and rn must stay projected out. So when asked for
        # it, de-duplicate in a leading CTE and let the paginating CTE read that instead of the
        # table. The filter travels with it — WHERE runs before de-duplication either way.
        #
        # The `deduplicated` CTE projects only `columns`, so everything the ROW_NUMBER window
        # orders by has to be one of them — enforced here (the base paginator applies the same
        # rule for the same reason) rather than left to a Synapse "Invalid column name" error.
        # Given that, a normalized key composes for free: the window's `LOWER(<key>) ASC,
        # <key> ASC` fold sits in a plain (non-DISTINCT) select over the de-duplicated CTE,
        # which T-SQL accepts, so no extra shape is needed.
        if distinct:
            self._validate_distinct_pagination(columns=columns, order_by=order_by)
            lead_cte = (
                f"deduplicated AS (\n"
                f"    SELECT DISTINCT {columns_csv}\n"
                f"    FROM {qualified_table}\n"
                f"    {where_sql}\n"
                f"),\n"
            )
            page_source, page_where = "deduplicated", ""
        else:
            lead_cte, page_source, page_where = "", qualified_table, where_sql

        return (
            f"WITH {lead_cte}paginated AS (\n"
            f"    SELECT {columns_csv}, ROW_NUMBER() OVER (ORDER BY {order_by_csv}) AS {rn_alias}\n"
            f"    FROM {page_source}\n"
            f"    {page_where}\n"
            f")\n"
            f"SELECT {columns_csv}\n"
            f"FROM paginated\n"
            f"WHERE {rn_alias} > {offset} AND {rn_alias} <= {offset + limit}\n"
            f"ORDER BY {rn_alias};"
        )
