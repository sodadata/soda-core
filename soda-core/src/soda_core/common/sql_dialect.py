from __future__ import annotations

import copy
import dataclasses
import logging
from abc import abstractmethod
from datetime import date, datetime, time, timezone
from numbers import Number
from textwrap import indent
from typing import Any, ClassVar, Optional, Tuple, final

from soda_core.common.data_source_results import QueryResult
from soda_core.common.dataset_identifier import DatasetIdentifier
from soda_core.common.datetime_conversions import convert_datetime_to_str, convert_str_to_datetime
from soda_core.common.exceptions import InvalidArgumentException, UnsupportedSqlStatementError
from soda_core.common.logging_constants import soda_logger
from soda_core.common.metadata_types import (
    ColumnMetadata,
    DataSourceNamespace,
    SamplerType,
    SodaDataTypeName,
    SqlDataType,
)
from soda_core.common.sql_ast import (
    ABS,
    ADD_INTERVAL,
    ALIAS,
    ALTER_TABLE,
    ALTER_TABLE_ADD_COLUMN,
    ALTER_TABLE_DROP_COLUMN,
    ANALYZE_TABLE,
    AND,
    ARITHMETIC,
    ASSIGNMENT,
    AVERAGE,
    CASE_WHEN,
    CAST,
    COALESCE,
    COLUMN,
    COMBINED_HASH,
    CONCAT,
    CONCAT_WS,
    COUNT,
    CREATE_INDEX_IF_NOT_EXISTS,
    CREATE_MATERIALIZED_VIEW,
    CREATE_SCHEMA_IF_NOT_EXISTS,
    CREATE_TABLE,
    CREATE_TABLE_AS_SELECT,
    CREATE_TABLE_COLUMN,
    CREATE_TABLE_IF_NOT_EXISTS,
    CREATE_VIEW,
    CTE,
    CURRENT_TIMESTAMP,
    DATE_ISO_TEXT,
    DATE_TRUNC,
    DELETE,
    DISTINCT,
    DROP_MATERIALIZED_VIEW,
    DROP_MATERIALIZED_VIEW_IF_EXISTS,
    DROP_TABLE,
    DROP_TABLE_IF_EXISTS,
    DROP_VIEW,
    DROP_VIEW_IF_EXISTS,
    EPOCH_SECONDS,
    EQ,
    EXISTS,
    FROM,
    FUNCTION,
    GROUP_BY,
    GT,
    GTE,
    IN,
    IN_SELECT,
    INSERT_INTO,
    INSERT_INTO_VIA_SELECT,
    INTO,
    IS_NOT_NULL,
    IS_NULL,
    JOIN,
    JSON_MERGE,
    LEFT_INNER_JOIN,
    LENGTH,
    LIKE,
    LIMIT,
    LITERAL,
    LOWER,
    LT,
    LTE,
    MAX,
    MIN,
    NEQ,
    NOT,
    NOT_LIKE,
    NULLIF,
    OFFSET,
    OR,
    ORDER_BY_ASC,
    ORDER_BY_DESC,
    ORDINAL_POSITION,
    PERCENTILE_WITHIN_GROUP,
    RANDOM,
    RAW_SQL,
    REGEX_LIKE,
    REGEXP_REPLACE,
    SELECT,
    SOURCE_COLUMN,
    STAR,
    STDDEV_SAMP,
    STRING_HASH,
    SUM,
    TIME_DELTA,
    TIMESTAMP_COERCE,
    TIMESTAMP_ISO_TEXT,
    TO_TIMEZONE,
    TUPLE,
    UNION,
    UNION_ALL,
    UPDATE,
    UPSERT,
    UPSERT_VIA_SELECT,
    VALUES,
    VALUES_ROW,
    VAR_SAMP,
    WHERE,
    WINDOW_FUNCTION,
    WITH,
    ComparisonMode,
    Operator,
    SqlColumnTerm,
    SqlExpression,
    SqlExpressionStr,
)
from soda_core.common.sql_utils import apply_sampling_to_sql
from soda_core.common.statements.table_types import FullyQualifiedObjectName, TableType
from typing_extensions import deprecated

logger: logging.Logger = soda_logger


def keep_last_prefix_part(dataset_prefix: Optional[list[Optional[str]]]) -> list[Optional[str]]:
    """The prefix of a dialect that names a dataset by its schema alone: the part nearest the dataset, so Soda Cloud's
    [database, schema] keeps the schema. An empty part raises, so metadata queries and schema DDL, which read the
    prefix through ``_normalize_dataset_prefix`` too, refuse it as names do.
    """
    parts: list[Optional[str]] = list(dataset_prefix or [])
    if "" in parts:
        raise InvalidArgumentException(f"A dataset's name can't have an empty part: {parts}")
    return parts[-1:]


class UnwrappedQualifiedName(str):
    """An already quoted, qualified name without its outer pair of quotes: ``db"."schema"."table``.

    ``SqlDialect.get_from_name_from_qualified_name`` returns it so that a qualified name can be handed to
    ``FROM``, which quotes whatever it gets. ``quote_default`` wraps it without escaping it; every other
    string it gets is one identifier and is escaped.
    """


class SqlDialect:
    """
    Extends DataSource with all logic to builds the SQL queries.
    Specific DataSource's can customize their SQL queries by subclassing SqlDialect,
    overriding methods of SqlDialect and returning the customized SqlDialect in DataSource._create_sql_dialect()
    """

    DEFAULT_QUOTE_CHAR = '"'
    # Alias of the CTE a paginated `SELECT DISTINCT` is de-duplicated in when its ORDER BY can't
    # be rendered on the distinct select itself. See `_paginated_select_statements`.
    DISTINCT_PAGE_CTE_NAME: str = "_soda_distinct_page"
    USES_SEMICOLONS_BY_DEFAULT: bool = True
    # Order of the page-window lines rendered by `_build_pagination_lines`. The base renders
    # LIMIT before OFFSET; grammars whose window is `OFFSET m ROWS / FETCH NEXT n ROWS ONLY`
    # (T-SQL, Trino, Athena, Oracle) set True instead of copying `build_select_sql` wholesale.
    OFFSET_BEFORE_LIMIT: bool = False
    SUPPORTS_DROP_TABLE_CASCADE: bool = True
    # Whether the dialect renders the data-plane statements and the dialect-specific expressions of
    # sql_ast. Off, each raises UnsupportedSqlStatementError or, where it is optional, renders
    # nothing, so no dialect emits one of them unverified; the ANSI expressions render everywhere,
    # flag or not. Not inherited: True only on a dialect class that sets it in its own body (see
    # __init_subclass__), so a dialect derived from a verified one stays off until it is verified
    # and opts in itself.
    SUPPORTS_DATA_PLANE_STATEMENTS: bool = False
    SQLGLOT_DIALECT: ClassVar[str]
    SODA_DATA_TYPE_SYNONYMS: tuple[tuple[SodaDataTypeName, ...]] = ()

    def __init__(self):
        self._data_type_name_synonym_mappings: dict[str, str] = self._build_data_type_name_synonym_mappings(
            self._get_data_type_name_synonyms()
        )
        self._warned_table_types: set[str] = set()

    def __init_subclass__(cls, sqlglot_dialect: str, **kwargs: Any):
        super().__init_subclass__(**kwargs)
        cls.SQLGLOT_DIALECT = sqlglot_dialect
        cls.SUPPORTS_DATA_PLANE_STATEMENTS = cls.__dict__.get("SUPPORTS_DATA_PLANE_STATEMENTS", False)

    # Data type handling

    def _build_data_type_name_synonym_mappings(self, data_type_name_synonyms: list[list[str]]) -> dict[str, str]:
        data_type_name_synonym_mappings: dict[str, str] = {}
        for data_type_name_synonym_list in data_type_name_synonyms:
            first_type_lower: str = data_type_name_synonym_list[0].lower()
            for data_type_name_synonym in data_type_name_synonym_list:
                data_type_name_synonym_mappings[data_type_name_synonym.lower()] = first_type_lower
        return data_type_name_synonym_mappings

    def _get_data_type_name_synonyms(self) -> list[list[str]]:
        # Implements data type synonyms
        # Each list should represent a list of synonyms
        return [
            # Eg for postgres
            # ["varchar", "character varying"],
            # ["char", "character"],
            # ["integer", "int", "int4"],
            # ["bigint", "int8"],
            # ["smallint", "int2"],
            # ["real", "float4"],
            # ["double precision", "float8"],
        ]

    def data_type_names_are_same_or_synonym(self, left_data_type_name: str, right_data_type_name: str) -> bool:
        left_data_type_name_lower: str = left_data_type_name.lower()
        right_data_type_name_lower: str = right_data_type_name.lower()
        if left_data_type_name_lower == right_data_type_name_lower:
            return True
        left_synonym_data_type_name: str = self._data_type_name_synonym_mappings.get(
            left_data_type_name_lower, left_data_type_name_lower
        )
        right_synonym_data_type_name: str = self._data_type_name_synonym_mappings.get(
            right_data_type_name_lower, right_data_type_name_lower
        )
        return left_synonym_data_type_name == right_synonym_data_type_name

    def get_data_source_data_type_name_for_soda_data_type_name(self, soda_data_type_name: SodaDataTypeName) -> str:
        return self.get_data_source_data_type_name_by_soda_data_type_names()[soda_data_type_name]

    @abstractmethod
    def get_data_source_data_type_name_by_soda_data_type_names(self) -> dict[SodaDataTypeName, str]:
        """
        Maps SodaDataTypeName's names to native data source type names.
        """
        raise NotImplementedError()

    @abstractmethod
    def get_soda_data_type_name_by_data_source_data_type_names(self) -> dict[str, SodaDataTypeName]:
        """
        Maps native data source type names to SodaDataTypeName's.

        Every key must be lowercase. Callers look up a `SqlDataType.name`, which is always
        lowercase, so a key with an uppercase letter would never match.
        """
        raise NotImplementedError()

    def is_same_data_type_for_dwh_column(self, expected: SqlDataType, actual: SqlDataType):
        return self.is_same_data_type_for_schema_check(expected=expected, actual=actual)

    def is_same_data_type_for_schema_check(self, expected: SqlDataType, actual: SqlDataType):
        if not self.data_type_names_are_same_or_synonym(expected.name, actual.name):
            return False
        if (
            isinstance(expected.character_maximum_length, int)
            and expected.character_maximum_length != actual.character_maximum_length
        ):
            return False
        if isinstance(expected.numeric_precision, int) and expected.numeric_precision != actual.numeric_precision:
            return False
        if isinstance(expected.numeric_scale, int) and expected.numeric_scale != actual.numeric_scale:
            return False
        if isinstance(expected.datetime_precision, int) and expected.datetime_precision != actual.datetime_precision:
            return False
        return True

    @classmethod
    def is_same_soda_data_type_with_synonyms(cls, expected: SodaDataTypeName, actual: SodaDataTypeName) -> bool:
        if expected == actual:
            return True

        for synonyms in cls.SODA_DATA_TYPE_SYNONYMS:
            if expected in synonyms and actual in synonyms:
                logger.debug(
                    f"In is_same_soda_data_type_with_synonyms, expected {expected} and actual {actual} are treated as the same"
                )
                return True

        return False

    def map_test_sql_data_type_to_data_source(self, source_data_type: SqlDataType) -> SqlDataType:
        test_data_type: str = source_data_type.name
        data_type_name: str = self.get_data_source_data_type_name_by_soda_data_type_names().get(test_data_type)
        if not data_type_name:
            raise ValueError(f"Unmapped data type: {test_data_type}")
        character_maximum_length: Optional[int] = (
            source_data_type.character_maximum_length if self.supports_data_type_character_maximum_length() else None
        )
        numeric_precision: Optional[int] = (
            source_data_type.numeric_precision if self.supports_data_type_numeric_precision() else None
        )
        numeric_scale: Optional[int] = (
            source_data_type.numeric_scale if self.supports_data_type_numeric_scale() else None
        )
        datetime_precision: Optional[int] = (
            source_data_type.datetime_precision if self.supports_data_type_datetime_precision() else None
        )
        return self.get_sql_data_type_class()(
            name=data_type_name,
            character_maximum_length=character_maximum_length,
            numeric_precision=numeric_precision,
            numeric_scale=numeric_scale,
            datetime_precision=datetime_precision,
        )

    def data_type_has_parameter_character_maximum_length(self, data_type_name) -> bool:
        return self.format_metadata_data_type(data_type_name).lower() in [
            "varchar",
            "char",
            "character varying",
            "character",
        ]

    def data_type_has_parameter_numeric_precision(self, data_type_name) -> bool:
        return self.format_metadata_data_type(data_type_name).lower() in ["numeric", "number", "decimal"]

    def data_type_has_parameter_numeric_scale(self, data_type_name) -> bool:
        return self.format_metadata_data_type(data_type_name).lower() in ["numeric", "number", "decimal"]

    def data_type_has_parameter_datetime_precision(self, data_type_name) -> bool:
        return self.format_metadata_data_type(data_type_name).lower() in [
            "timestamp",
            "timestamp without time zone",
            "timestamptz",
            "timestamp with time zone",
            "time",
            "time with time zone",
        ]

    # SQL generation

    def quote_default(self, identifier: Optional[str]) -> Optional[str]:
        if not isinstance(identifier, str) or len(identifier) == 0:
            return None
        return f"{self.DEFAULT_QUOTE_CHAR}{self._quoted_identifier_body(identifier)}{self.DEFAULT_QUOTE_CHAR}"

    def _quoted_identifier_body(self, identifier: str) -> str:
        """What goes between the quotes: the escaped identifier, or an ``UnwrappedQualifiedName`` as it is."""
        if isinstance(identifier, UnwrappedQualifiedName):
            return identifier
        return self._escape_quoted_identifier(identifier)

    def _escape_quoted_identifier(self, identifier: str) -> str:
        """Escape the identifier so it cannot close the quotes ``quote_default`` wraps it in.

        The default is the SQL standard rule: double every embedded quote character. Override for
        dialects that escape differently (BigQuery uses a backslash, SQL Server doubles only ``]``).
        """
        return identifier.replace(self.DEFAULT_QUOTE_CHAR, self.DEFAULT_QUOTE_CHAR * 2)

    def quote_for_ddl(self, identifier: Optional[str]) -> Optional[str]:
        """Quote an identifier for use in DDL statements (CREATE, DROP, ALTER).

        Most databases use the same quoting for DDL and DML. Override this method
        for databases that use different quoting (e.g., Athena uses backticks for
        DDL/Hive parser but double quotes for DML/Trino parser).
        """
        return self.quote_default(identifier)

    def _convert_fqn_for_ddl(self, pre_quoted_name: str) -> str:
        """Convert a fully qualified name already quoted with quote_default to DDL quoting.

        This is a no-op when quote_default and quote_for_ddl use the same quote character.
        Override quote_for_ddl to change DDL quoting behavior.

        The conversion splits on dots (the FQN separator), strips the DML quote character
        from each part, and re-quotes with quote_for_ddl. This avoids a blind string replace
        that could corrupt identifiers containing the quote character as a literal.
        """
        dml_quote = self.quote_default("x")[0] if self.quote_default("x") else '"'
        ddl_quote = self.quote_for_ddl("x")[0] if self.quote_for_ddl("x") else '"'
        if dml_quote == ddl_quote:
            return pre_quoted_name
        parts = pre_quoted_name.split(".")
        converted = []
        for part in parts:
            stripped = part.strip(dml_quote)
            converted.append(self.quote_for_ddl(stripped) if stripped else part)
        return ".".join(converted)

    def build_fully_qualified_sql_name(self, dataset_identifier: DatasetIdentifier) -> str:
        return self.qualify_dataset_name(
            dataset_prefix=dataset_identifier.prefixes, dataset_name=dataset_identifier.dataset_name
        )

    def qualify_dataset_name(self, dataset_prefix: Optional[list[Optional[str]]], dataset_name: str) -> str:
        """
        The quoted, fully qualified name of a dataset, the one FROM and JOIN write too. A dialect adapts the prefix
        in ``_normalize_dataset_prefix`` and leaves this method alone.
        """
        # None is a part that isn't there, such as a connection without a database. An empty part is a mistake, in a
        # DQN or in a warehouse prefix. Checked as given, before the dialect's prefix hook runs, so the error names the
        # whole dataset even when the hook refuses an empty part itself. Checked again after it, since a hook can join
        # or drop parts, and split one into parts.
        given: list[Optional[str]] = [*(dataset_prefix or []), dataset_name]
        if "" in given:
            raise InvalidArgumentException(f"A dataset's name can't have an empty part: {given}")
        parts: list[Optional[str]] = [*self._normalize_dataset_prefix(dataset_prefix), dataset_name]
        if "" in parts:
            raise InvalidArgumentException(f"A dataset's name can't have an empty part: {given}")
        return ".".join(self.quote_default(p) for p in parts if p is not None)

    def _normalize_dataset_prefix(self, dataset_prefix: Optional[list[Optional[str]]]) -> list[Optional[str]]:
        """The prefix parts a dataset's qualified name is built from, for dialects whose DQN prefix differs."""
        return list(dataset_prefix) if dataset_prefix else []

    def literal(self, o: object) -> str:
        if o is None:
            return "NULL"
        elif isinstance(o, Number) and not isinstance(
            o, bool
        ):  # We don't want to interpret booleans as numbers. In Python a boolean is a subclass of int, so we have to explicitly check it
            return self.literal_number(o)
        elif isinstance(o, str):
            return self.literal_string(o)
        elif isinstance(o, datetime):
            if o.tzinfo is None:
                return self.literal_datetime(o)
            else:
                return self.literal_datetime_with_tz(o)
        elif isinstance(o, time):
            return self.literal_time(o)
        elif isinstance(o, date):
            return self.literal_date(o)
        elif isinstance(o, list) or isinstance(o, set) or isinstance(o, tuple):
            return self.literal_list(o)
        elif isinstance(o, bool):
            return self.literal_boolean(o)
        elif isinstance(o, LITERAL):  # If someone passes a LITERAL object, we want to use the value
            return self.literal(o.value)
        elif isinstance(o, SqlExpression):  # A value the data source computes, e.g. CURRENT_TIMESTAMP()
            return self.build_expression_sql(o)
        raise RuntimeError(f"Cannot convert type {type(o)} to a SQL literal: {o}")

    def literal_number(self, value: Number):
        if value is None:
            return None
        return str(value)

    def literal_string(self, value: str) -> Optional[str]:
        if value is None:
            return None
        return "'" + self.escape_string(value) + "'"

    def literal_list(self, l: list):
        if l is None:
            return None
        return "(" + (",".join([self.literal(e) for e in l])) + ")"

    def literal_date(self, date: date):
        # Not strftime("%Y-%m-%d"): C strftime does not zero-pad years < 1000 on glibc,
        # producing literals like DATE '200-12-17' that Spark/Databricks reject.
        return f"DATE '{date.isoformat()}'"

    def literal_datetime(self, datetime: datetime):
        return f"'{datetime.isoformat()}'"

    def literal_time(self, time: time):
        time_str: str = time.strftime("%H:%M:%S.%f")
        return f"'{time_str}'"

    def literal_datetime_with_tz(self, datetime: datetime):
        # Can be overloaded if the subclass does not support timezones (may have to do conversion yourself)
        # We assume that all timestamps are stored in UTC.
        # See Fabric for an example
        return self.literal_datetime(datetime)

    @staticmethod
    def _typed_timestamp_str(dt: datetime) -> str:
        """Render the wall-clock string for a typed timestamp literal, in UTC.

        A tz-aware datetime is normalized to UTC first (``strftime`` alone drops
        tzinfo and would emit local wall-clock against a UTC-typed column). A
        naive datetime is assumed to already be UTC and rendered as-is.
        Sub-second precision is truncated.
        """
        if dt.tzinfo is not None:
            dt = dt.astimezone(timezone.utc)
        return dt.strftime("%Y-%m-%d %H:%M:%S")

    def literal_timestamp_typed(self, dt: datetime) -> str:
        """Typed timestamp literal for use inside timestamp arithmetic
        (TIME_DELTA / ADD_INTERVAL operands), where some engines refuse a bare
        string literal (duckdb in particular). Truncates sub-second precision.
        Not a replacement for ``literal_datetime``, which renders comparison
        literals.
        """
        return f"TIMESTAMP '{self._typed_timestamp_str(dt)}'"

    def literal_boolean(self, boolean: bool):
        return "TRUE" if boolean is True else "FALSE"

    def escape_string(self, value: str):
        # string_literal: str = re.sub(r"(\\.)", r"\\\1", value)
        string_literal: str = value.replace("'", "''")
        return string_literal

    def apply_default_add_semicolon(self, add_semicolon: Optional[bool]) -> bool:
        return add_semicolon if add_semicolon is not None else self.USES_SEMICOLONS_BY_DEFAULT

    def create_schema_if_not_exists_sql(self, prefixes: list[str], add_semicolon: Optional[bool] = None) -> str:
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        assert len(prefixes) == 2, f"Expected 2 prefixes, got {len(prefixes)}"
        schema_name: str = prefixes[1]
        quoted_schema_name: str = self.quote_for_ddl(schema_name)
        return f"CREATE SCHEMA IF NOT EXISTS {quoted_schema_name}" + (";" if add_semicolon else "")

    def post_schema_create_sql(self, prefixes: list[str]) -> Optional[list[str]]:
        """Optional list of SQL commands to execute after schema is created (e.g. to set permissions)"""
        return None

    def select_all_paginated_sql(
        self,
        dataset_identifier: DatasetIdentifier,
        columns: list[SqlColumnTerm],
        filter: Optional[str],
        order_by: list[SqlColumnTerm],
        limit: int,
        offset: int,
        normalize_key_columns: frozenset[str] = frozenset(),
        distinct: bool = False,
    ) -> str:
        """Render one page of a SELECT over a dataset.

        ``columns`` and ``order_by`` each take a ``SqlColumnTerm``: a plain column NAME, or an
        expression the caller built itself. soda-reconciliation uses the latter for per-column
        expressions — it projects ``(<expr>) AS "<column>"`` and orders by ``(<expr>)`` — so the
        dialect renders terms it cannot introspect. That is why the code below tests
        ``isinstance(..., str)`` before treating a term as a name: only a name can be matched
        against the projection or looked up in ``normalize_key_columns``.

        ``distinct=True`` renders ``SELECT DISTINCT``, de-duplicating on the projected
        columns. Callers must render distinct through this parameter rather than by
        rewriting the returned SQL: dialects are free to emit shapes (CTEs, ROW_NUMBER
        pagination) in which the leading ``SELECT`` token is not the one to modify.

        ``normalize_key_columns`` case-folds the ORDER BY for the listed key columns (see
        ``_order_by_key``). For how it composes with ``distinct``, see
        ``_paginated_select_statements``.
        """
        pagination_elements = self.pagination_statements(limit=limit, offset=offset)
        if pagination_elements is None:
            # A dialect that declares no trailing pagination must own the whole paginated
            # select (Synapse overrides this method with its ROW_NUMBER CTE shape).
            raise ValueError(
                f"{type(self).__name__} declares pagination_statements() -> None but does not "
                f"override select_all_paginated_sql"
            )
        statements = [
            *self._paginated_select_statements(
                dataset_identifier=dataset_identifier,
                columns=columns,
                filter=filter,
                order_by=order_by,
                normalize_key_columns=normalize_key_columns,
                distinct=distinct,
            ),
            *pagination_elements,
        ]

        return self.build_select_sql(statements)

    def pagination_statements(self, limit: int, offset: int) -> Optional[list]:
        """The trailing pagination elements of one page, or ``None``.

        The elements a paginated select carries AFTER its ORDER BY — the page window. The
        per-dialect SPELLING and ORDER of the rendered clause are owned by
        ``build_select_sql`` and the ``_build_limit_sql`` / ``_build_offset_sql`` hooks
        (the base renders ``LIMIT n / OFFSET m``, T-SQL renders ``OFFSET m ROWS`` before
        ``FETCH NEXT n ROWS ONLY``), so this list carries no ordering information — it
        declares WHAT the page window is, and rendering it through ``build_select_sql``
        yields the dialect's own clause.

        ``None`` declares that this dialect does not paginate with a trailing clause at
        all. Such a dialect (Synapse dedicated pools paginate with a ROW_NUMBER() CTE
        wrapped around the query) MUST override ``select_all_paginated_sql`` wholesale;
        the base implementation refuses to render for it. Callers that need to append a
        pagination clause to SQL they do not control (soda-reconciliation's
        ``${soda.PAGINATION}`` marker) read ``None`` as "this dialect cannot serve that".
        """
        return [LIMIT(limit), OFFSET(offset)]

    def pagination_clause_sql(
        self,
        order_by: list[SqlColumnTerm],
        limit: int,
        offset: int,
        normalize_key_columns: frozenset[str] = frozenset(),
    ) -> Optional[str]:
        """This dialect's ORDER BY + page-window clause on its own, or ``None``.

        For appending one page's pagination to SQL the engine does not control
        (soda-reconciliation replaces its ``${soda.PAGINATION}`` marker with this).
        Renders through ``_order_by_key`` and ``_build_pagination_lines``, so the key
        normalization, the clause spellings and the window order are exactly the ones
        ``select_all_paginated_sql`` renders — nothing is extracted from a full select.

        ``None`` mirrors ``pagination_statements``: a wrapping paginator (Synapse's
        ROW_NUMBER CTE) has no trailing clause to hand out, and the caller owns the
        refusal message.
        """
        pagination_elements = self.pagination_statements(limit=limit, offset=offset)
        if pagination_elements is None:
            return None
        elements = [
            *(term for column in order_by for term in self._order_by_key(column, normalize_key_columns)),
            *pagination_elements,
        ]
        return "\n".join(self._build_pagination_lines(elements))

    def _paginated_select_statements(
        self,
        dataset_identifier: DatasetIdentifier,
        columns: list[SqlColumnTerm],
        filter: Optional[str],
        order_by: list[SqlColumnTerm],
        normalize_key_columns: frozenset[str],
        distinct: bool,
    ) -> list:
        """The elements of a paginated select except LIMIT/OFFSET, which each dialect appends in
        the order its grammar wants (base: LIMIT then OFFSET; T-SQL: OFFSET then FETCH NEXT).

        This is where `distinct` and `normalize_key_columns` compose, so the rule lives in one
        place for every AST-based paginator:

        - Neither, or only one of them, renders the flat select both features rendered before —
          byte-for-byte unchanged.
        - Both is not expressible flat. SQL requires every ORDER BY term of a `SELECT DISTINCT`
          to appear in its select list, and `_order_by_key`'s case-fold (`LOWER(<key>)`) is
          deliberately NOT projected: callers read the page's rows positionally, so the
          projection has to stay exactly `columns`. So instead of widening the projection, we
          de-duplicate in a CTE and order/paginate that CTE — the same "de-duplicate in an inner
          scope" shape the Synapse paginator already uses for its ROW_NUMBER fold.

        Semantics are unchanged by the wrapper: `LOWER(<key>)` is a function of the projected
        key, so de-duplicating before ordering cannot reorder anything, and DISTINCT still
        applies before LIMIT/OFFSET, so pages neither overlap nor carry duplicates.

        Why not use the CTE for every distinct page and drop the flat shape? Because the CTE is
        not a superset. Its outer select reads from the CTE, so it can only render terms that
        resolve against the CTE's OUTPUT columns; the flat select renders against the BASE
        table. A caller-built expression term (`("a" || "b")`, projected as `... AS "k2"`) is
        only in scope in the flat shape — inside the CTE shape it fails to bind. So the flat
        shape is not a convenience, it is the only one that serves expression callers, and
        `_validate_distinct_page_cte` rejects the combination neither shape can serve.
        """
        where_clauses = []

        if filter:
            where_clauses.append(SqlExpressionStr(filter))

        order_by_terms = [term for c in order_by for term in self._order_by_key(c, normalize_key_columns)]

        if distinct:
            self._validate_distinct_pagination(columns=columns, order_by=order_by)
            if any(isinstance(column, str) and column in normalize_key_columns for column in order_by):
                self._validate_distinct_page_cte(columns=columns, order_by=order_by)
                return [
                    WITH(
                        [
                            CTE(self.DISTINCT_PAGE_CTE_NAME).AS(
                                [
                                    SELECT(columns or [STAR()], distinct=True),
                                    FROM(
                                        table_name=dataset_identifier.dataset_name,
                                        table_prefix=dataset_identifier.prefixes,
                                    ),
                                    WHERE.optional(AND.optional(where_clauses)),
                                ]
                            )
                        ]
                    ),
                    SELECT(columns or [STAR()]),
                    FROM(table_name=self.DISTINCT_PAGE_CTE_NAME),
                    *order_by_terms,
                ]

        return [
            SELECT(columns or [STAR()], distinct=distinct),
            FROM(table_name=dataset_identifier.dataset_name, table_prefix=dataset_identifier.prefixes),
            WHERE.optional(AND.optional(where_clauses)),
            *order_by_terms,
        ]

    def _validate_distinct_pagination(self, columns: list[SqlColumnTerm], order_by: list[SqlColumnTerm]) -> None:
        """A DISTINCT page can only be ordered by columns it projects.

        Postgres ("for SELECT DISTINCT, ORDER BY expressions must appear in select list"), T-SQL
        ("ORDER BY items must appear in the select list if SELECT DISTINCT is specified") and
        BigQuery all reject an ORDER BY term that isn't derivable from the projection — and the
        Synapse paginator additionally reads its order-by columns out of a de-duplicated CTE that
        projects only `columns`. Fail here, naming the offending column, instead of shipping SQL
        the warehouse will reject (or, on a lenient dialect, silently ordering a page differently
        than its strict siblings would).
        """
        if not columns:
            # No explicit projection -> `SELECT DISTINCT *` projects every column.
            return
        # Only plain column NAMES can be matched against the projection by name. A caller may
        # also pass built expression terms (soda-reconciliation orders a side by a per-column
        # SQL expression, projected as `(<expr>) AS "<col>"`); those are the caller's own
        # terms, matched to its own projection, so this validation has nothing to say about
        # them. Skipping them is what keeps the check a real check for the string case
        # instead of a false alarm for every expression caller.
        missing_order_by_columns = [column for column in order_by if isinstance(column, str) and column not in columns]
        if missing_order_by_columns:
            raise ValueError(
                f"select_all_paginated_sql(distinct=True) can only order by projected columns, but "
                f"order_by {missing_order_by_columns} is not in columns {columns}"
            )

    def _validate_distinct_page_cte(self, columns: list[SqlColumnTerm], order_by: list[SqlColumnTerm]) -> None:
        """The de-duplicating CTE shape only works when every term is a plain column NAME.

        The flat shape renders against the BASE table, so a caller-built expression term is
        in scope there. The CTE shape does not: its outer select reads from the CTE, whose
        output columns are the projection's ALIASES. Re-rendering `("a" || "b")` outside that
        scope resolves to something else, or — on Postgres, DuckDB and BigQuery — fails with
        `column "a" does not exist`. The two shapes are therefore not interchangeable, and
        their union is not expressible: a case-folded plain key NEEDS the CTE, an expression
        term needs the flat select.

        No caller hits this today (reference_diff is the only `distinct=True` caller and it
        does not normalize keys), so this is a tripwire, not a live path. Raise a named error
        naming the offending terms rather than let the next caller debug a warehouse binder
        error. The way out is for the caller to fold the term itself and leave that column out
        of `normalize_key_columns` — the same thing it already does for a column that has an
        expression.
        """
        expression_terms = [term for term in (*columns, *order_by) if not isinstance(term, str)]
        if expression_terms:
            raise ValueError(
                f"select_all_paginated_sql(distinct=True) cannot combine normalize_key_columns with "
                f"caller-built expression terms {expression_terms}: the case-fold needs a "
                f"de-duplicating CTE, and an expression term cannot be rendered outside it. Fold the "
                f"term in the caller and omit that column from normalize_key_columns."
            )

    def _order_by_key(self, column: SqlColumnTerm, normalize_key_columns: frozenset[str]) -> list[ORDER_BY_ASC]:
        """ORDER BY element(s) for one key column.

        Default-off: only columns the caller explicitly asked to normalize get case-folded (for
        cross-source text-key parity); every other column renders exactly as before, so existing
        paginated SQL is byte-for-byte unchanged.

        A normalized column also gets the RAW column appended as a deterministic tiebreaker.
        LOWER() is not a total order — 'ABC' and 'abc' tie — and reconciliation re-executes this
        query once per LIMIT/OFFSET page, so without a stable secondary sort the tied rows could
        reorder across page boundaries and be silently skipped or duplicated in the stream.

        ``column`` may also be a built ``SqlExpression`` rather than a column name — callers
        order by a per-column SQL expression (soda-reconciliation's per-side column
        expressions). Only a NAME can be looked up in ``normalize_key_columns``, and an
        expression term is already the exact thing to order by, so it is emitted as-is; a
        caller that needs such a term folded builds the fold itself.
        """
        if isinstance(column, str) and column in normalize_key_columns:
            return [ORDER_BY_ASC(self.order_by_key_expression(column)), ORDER_BY_ASC(column)]
        return [ORDER_BY_ASC(column)]

    def order_by_key_expression(self, column: str) -> SqlExpression:
        """Case-fold a key column for case-insensitive ORDER BY, returned as an AST expression so
        each dialect renders LOWER() its own way (instead of a hand-built f-string).

        This is the fold hook the AST-based pagination paths route through: base
        `select_all_paginated_sql` (via `_order_by_key`), the SQL Server OFFSET/FETCH override, and
        Oracle. (Synapse's ROW_NUMBER paginator hand-builds raw SQL and folds the safe-quoted
        identifier directly, because the AST's `COLUMN` node quotes via `quote_default`, which does
        not escape an embedded `]`.) Invoked only when the caller activates text-key
        normalization (default-off), so existing ORDER BY rendering is untouched. A dialect that
        already orders text case-insensitively (e.g. Salesforce/SOQL) overrides this to identity
        (`COLUMN(column)`) — and in practice such a side is never asked to normalize.
        """
        return LOWER(COLUMN(column))

    #########################################################
    # CREATE TABLE
    #########################################################
    def build_create_table_sql(
        self, create_table: CREATE_TABLE | CREATE_TABLE_IF_NOT_EXISTS, add_semicolon: Optional[bool] = None
    ) -> str:
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        create_table = self._create_table_with_primary_key_columns_not_null(create_table)
        create_table_sql = self._build_create_table_statement_sql(create_table)

        column_clauses: list[str] = [self._build_create_table_column(column) for column in create_table.columns]
        primary_key_clause: Optional[str] = self._build_create_table_primary_key(create_table)
        if primary_key_clause is not None:
            column_clauses.append(primary_key_clause)

        create_table_sql = create_table_sql + "(\n" + ",\n".join(column_clauses) + "\n)"
        table_properties_sql: str = self._build_create_table_properties_sql()
        if table_properties_sql:
            create_table_sql = f"{create_table_sql} {table_properties_sql}"
        table_storage_sql: str = (
            self._build_create_table_storage_sql(create_table) if self.SUPPORTS_DATA_PLANE_STATEMENTS else ""
        )
        if table_storage_sql:
            create_table_sql = f"{create_table_sql} {table_storage_sql}"
        return create_table_sql + (";" if add_semicolon else "")

    def _build_create_table_properties_sql(self) -> str:
        """Dialect-specific table-level clauses, rendered after the column list in a CREATE TABLE
        and before AS in a CTAS. Empty for every dialect that needs none."""
        return ""

    def _build_create_table_storage_sql(self, create_table: CREATE_TABLE | CREATE_TABLE_IF_NOT_EXISTS) -> str:
        """Storage clause for one table, from its hints (``update_heavy``), rendered after the table
        properties when SUPPORTS_DATA_PLANE_STATEMENTS is set. Empty for every dialect that has no such
        knob."""
        return ""

    def _create_table_with_primary_key_columns_not_null(
        self, create_table: CREATE_TABLE | CREATE_TABLE_IF_NOT_EXISTS
    ) -> CREATE_TABLE | CREATE_TABLE_IF_NOT_EXISTS:
        # A primary-key column is NOT NULL by definition. Most databases imply this when a PRIMARY
        # KEY is declared, but some (DB2, and NOT ENFORCED keys on BigQuery/Synapse) reject a
        # primary key on a nullable column, so mark the columns NOT NULL explicitly. Returns a copy
        # so the caller's object is never mutated; returned unchanged when there is no primary key.
        primary_key_column_names = create_table.primary_key_column_names
        if not primary_key_column_names:
            return create_table
        create_table = copy.deepcopy(create_table)
        pk_names: set[str] = set(primary_key_column_names)
        for column in create_table.columns:
            if column.name in pk_names:
                column.nullable = False
        return create_table

    def _build_create_table_primary_key(self, create_table: CREATE_TABLE | CREATE_TABLE_IF_NOT_EXISTS) -> Optional[str]:
        """Build the standard-SQL ``PRIMARY KEY (<cols>)`` table constraint clause,
        or ``None`` when no primary key is declared (no clause is emitted).
        """
        primary_key_column_names = create_table.primary_key_column_names
        if not primary_key_column_names:
            return None
        quoted_columns: str = ", ".join(
            self._quote_column_for_create_table(column_name) for column_name in primary_key_column_names
        )
        return f"\tPRIMARY KEY ({quoted_columns})"

    def _build_create_table_statement_sql(self, create_table: CREATE_TABLE | CREATE_TABLE_IF_NOT_EXISTS) -> str:
        if_not_exists_sql: str = "IF NOT EXISTS" if isinstance(create_table, CREATE_TABLE_IF_NOT_EXISTS) else ""
        table_name: str = self._convert_fqn_for_ddl(create_table.fully_qualified_table_name)
        create_table_sql: str = f"CREATE TABLE {if_not_exists_sql} {table_name} "
        return create_table_sql

    def _build_create_table_column(self, create_table_column: CREATE_TABLE_COLUMN) -> str:
        column_name_quoted: str = self._quote_column_for_create_table(create_table_column.name)
        column_type_sql: str = self._build_create_table_column_type(create_table_column)

        is_nullable_sql: str = (
            " NOT NULL" if (create_table_column.nullable is False and self._is_not_null_ddl_supported()) else ""
        )
        default_sql: str = (
            f" DEFAULT {self.literal(create_table_column.default)}" if create_table_column.default else ""
        )

        return f"\t{column_name_quoted} {column_type_sql}{is_nullable_sql}{default_sql}"

    def _build_create_table_column_type(self, create_table_column: CREATE_TABLE_COLUMN) -> str:
        assert isinstance(create_table_column.type, SqlDataType)

        # Work on a shallow copy so the strip pass below doesn't mutate the
        # caller's SqlDataType. Cross-source flows reuse a single source-side
        # SqlDataType across two dialects (source render + target render); if
        # the first render zeroed e.g. numeric_precision, the second render
        # would see the already-stripped value.
        sql_data_type: SqlDataType = dataclasses.replace(create_table_column.type)

        # Strip precision/length fields that don't apply to this column's data type.
        # Some source extensions populate multiple precision fields from a single
        # cursor-description value (e.g. postgres sets numeric_precision AND
        # datetime_precision from column.precision); without this filter,
        # get_sql_data_type_str_with_parameters() picks the first non-None and would
        # emit e.g. `timestamp(2)` from a leaked numeric_precision even after a
        # subsequent dialect-level safeguard zeros datetime_precision.
        type_name: str = sql_data_type.name
        if not self.data_type_has_parameter_character_maximum_length(type_name):
            sql_data_type.character_maximum_length = None
        if not self.data_type_has_parameter_numeric_precision(type_name):
            sql_data_type.numeric_precision = None
        if not self.data_type_has_parameter_numeric_scale(type_name):
            sql_data_type.numeric_scale = None
        if not self.data_type_has_parameter_datetime_precision(type_name):
            sql_data_type.datetime_precision = None

        if not self.supports_data_type_character_maximum_length():
            sql_data_type.character_maximum_length = None
        if not self.supports_data_type_numeric_precision():
            sql_data_type.numeric_precision = None
        if not self.supports_data_type_numeric_scale():
            sql_data_type.numeric_scale = None
        if not self.supports_data_type_datetime_precision():
            sql_data_type.datetime_precision = None

        return sql_data_type.get_sql_data_type_str_with_parameters()

    def _quote_column_for_create_table(self, column_name: str) -> str:
        return self.quote_for_ddl(column_name)

    def _is_not_null_ddl_supported(self) -> bool:
        return True

    def build_create_table_as_select_sql(
        self,
        create_table_as_select: CREATE_TABLE_AS_SELECT,
        add_semicolon: Optional[bool] = None,
        add_parenthesis: bool = True,
    ) -> str:
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        pre_parenthesis_sql: str = "(" if add_parenthesis else ""
        post_parenthesis_sql: str = ")" if add_parenthesis else ""
        table_properties_sql: str = self._build_create_table_properties_sql()
        table_properties_prefix: str = f"{table_properties_sql} " if table_properties_sql else ""
        result_sql: str = (
            f"CREATE TABLE {create_table_as_select.fully_qualified_table_name} {table_properties_prefix}AS "
        )
        result_sql += (
            f"{pre_parenthesis_sql}\n{self.build_select_sql(create_table_as_select.select_elements, add_semicolon=False)}{post_parenthesis_sql}"
            + (";" if add_semicolon else "")
        )
        return result_sql

    #########################################################
    # ALTER TABLE
    #########################################################
    def build_alter_table_sql(self, alter_table: ALTER_TABLE, add_semicolon: Optional[bool] = None) -> str:
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        if isinstance(alter_table, ALTER_TABLE_ADD_COLUMN):
            return self._build_alter_table_add_column_sql(alter_table, add_semicolon)
        elif isinstance(alter_table, ALTER_TABLE_DROP_COLUMN):
            return self._build_alter_table_drop_column_sql(alter_table, add_semicolon)
        else:
            raise ValueError(f"Unexpected alter table type: {alter_table.__class__.__name__}")

    def _build_alter_table_add_column_sql(
        self, alter_table: ALTER_TABLE_ADD_COLUMN, add_semicolon: Optional[bool] = None, add_parenthesis: bool = False
    ) -> str:
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        column_name_quoted: str = self._quote_column_for_create_table(alter_table.column.name)
        column_type_sql: str = self._build_create_table_column_type(alter_table.column)
        is_nullable_sql: str = (
            " NOT NULL" if (alter_table.column.nullable is False and self._is_not_null_ddl_supported()) else ""
        )
        default_sql: str = f" DEFAULT {self.literal(alter_table.column.default)}" if alter_table.column.default else ""
        pre_parenthesis_sql: str = "(" if add_parenthesis else ""
        post_parenthesis_sql: str = ")" if add_parenthesis else ""
        table_name: str = self._convert_fqn_for_ddl(alter_table.fully_qualified_table_name)
        return (
            f"ALTER TABLE {table_name} {self._get_add_column_sql_expr()} {pre_parenthesis_sql}{column_name_quoted} {column_type_sql}{is_nullable_sql}{default_sql}{post_parenthesis_sql}"
            + (";" if add_semicolon else "")
        )

    def _get_add_column_sql_expr(self) -> str:
        return "ADD COLUMN"

    def _build_alter_table_drop_column_sql(
        self, alter_table: ALTER_TABLE_DROP_COLUMN, add_semicolon: Optional[bool] = None
    ) -> str:
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        column_name_quoted: str = self._quote_column_for_create_table(alter_table.column_name)
        table_name: str = self._convert_fqn_for_ddl(alter_table.fully_qualified_table_name)
        return f"ALTER TABLE {table_name} DROP COLUMN {column_name_quoted}" + (";" if add_semicolon else "")

    def drop_column_supported(self) -> bool:
        return True

    #########################################################
    # DROP TABLE
    #########################################################
    def build_drop_table_sql(
        self, drop_table: DROP_TABLE | DROP_TABLE_IF_EXISTS, add_semicolon: Optional[bool] = None
    ) -> str:
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        if_exists_sql: str = "IF EXISTS " if isinstance(drop_table, DROP_TABLE_IF_EXISTS) else ""
        cascade_sql: str = (
            " CASCADE" if getattr(drop_table, "cascade", False) and self.SUPPORTS_DROP_TABLE_CASCADE else ""
        )
        table_name: str = self._convert_fqn_for_ddl(drop_table.fully_qualified_table_name)
        return f"DROP TABLE {if_exists_sql}{table_name}{cascade_sql}" + (";" if add_semicolon else "")

    #########################################################
    # INSERT INTO
    #########################################################
    def build_insert_into_sql(self, insert_into: INSERT_INTO, add_semicolon: Optional[bool] = None) -> str:
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        insert_into_sql: str = f"INSERT INTO {insert_into.fully_qualified_table_name}"
        insert_into_sql += self._build_insert_into_columns_sql(insert_into)
        insert_into_sql += self._build_insert_into_values_sql(insert_into)
        return insert_into_sql + (";" if add_semicolon else "")

    def _build_insert_into_columns_sql(self, insert_into: INSERT_INTO) -> str:
        columns_sql: str = " (" + ", ".join([self.build_expression_sql(column) for column in insert_into.columns]) + ")"
        return columns_sql

    def build_insert_into_via_select_sql(
        self, insert_into_via_select: INSERT_INTO_VIA_SELECT, add_semicolon: Optional[bool] = None
    ) -> str:
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        insert_into_sql: str = f"INSERT INTO {insert_into_via_select.fully_qualified_table_name}\n"
        insert_into_sql += self._build_insert_into_columns_sql(insert_into_via_select) + "\n"
        insert_into_sql += (
            "(\n" + self.build_select_sql(insert_into_via_select.select_elements, add_semicolon=False) + "\n)"
        )
        return insert_into_sql + (";" if add_semicolon else "")

    def _build_insert_into_values_sql(self, insert_into: INSERT_INTO) -> str:
        values_sql: str = " VALUES\n" + ",\n".join(
            [self._build_insert_into_values_row_sql(value) for value in insert_into.values]
        )
        return values_sql

    def build_cte_values_sql(self, values: VALUES, alias_columns: list[COLUMN] | None) -> str:
        return " VALUES\n" + ",\n".join([self.build_expression_sql(value) for value in values.values])

    def _build_insert_into_values_row_sql(self, values: VALUES_ROW) -> str:
        values_sql: str = "(" + ", ".join([self.literal(value) for value in values.values]) + ")"
        # We used to have this line here to escape special characters.
        # But this doesn't accurately insert text fields with escaped characters (such as newlines): values_sql = self.encode_string_for_sql(values_sql)
        return values_sql

    #########################################################
    # CREATE VIEW
    #########################################################
    def build_create_view_sql(
        self, create_view: CREATE_VIEW, add_semicolon: Optional[bool] = None, add_parenthesis: bool = True
    ) -> str:
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        pre_parenthesis_sql: str = "(" if add_parenthesis else ""
        post_parenthesis_sql: str = ")" if add_parenthesis else ""
        select_sql: str = self.build_select_sql(create_view.select_elements, add_semicolon=False)
        return (
            f"CREATE VIEW {create_view.fully_qualified_view_name} AS {pre_parenthesis_sql}\n{select_sql}{post_parenthesis_sql}\n"
            + (";" if add_semicolon else "")
        )

    def build_drop_view_sql(
        self, drop_view: DROP_VIEW | DROP_VIEW_IF_EXISTS, add_semicolon: Optional[bool] = None
    ) -> str:
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        if_exists_sql: str = "IF EXISTS " if isinstance(drop_view, DROP_VIEW_IF_EXISTS) else ""
        return f"DROP VIEW {if_exists_sql}{drop_view.fully_qualified_view_name}" + (";" if add_semicolon else "")

    #########################################################
    # CREATE MATERIALIZED VIEW
    #########################################################
    def build_create_materialized_view_sql(
        self,
        create_materialized_view: CREATE_MATERIALIZED_VIEW,
        add_semicolon: Optional[bool] = None,
        add_parenthesis: bool = True,
    ) -> str:
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        pre_parenthesis_sql: str = "(" if add_parenthesis else ""
        post_parenthesis_sql: str = ")" if add_parenthesis else ""
        select_sql: str = self.build_select_sql(create_materialized_view.select_elements, add_semicolon=False)
        return (
            f"CREATE MATERIALIZED VIEW {create_materialized_view.fully_qualified_view_name} AS {pre_parenthesis_sql}\n{select_sql}{post_parenthesis_sql}\n"
            + (";" if add_semicolon else "")
        )

    def build_drop_materialized_view_sql(
        self, drop_view: DROP_MATERIALIZED_VIEW | DROP_MATERIALIZED_VIEW_IF_EXISTS, add_semicolon: Optional[bool] = None
    ) -> str:
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        if_exists_sql: str = "IF EXISTS " if isinstance(drop_view, DROP_MATERIALIZED_VIEW_IF_EXISTS) else ""
        return f"DROP MATERIALIZED VIEW {if_exists_sql}{drop_view.fully_qualified_view_name}" + (
            ";" if add_semicolon else ""
        )

    #########################################################
    # DATA PLANE STATEMENTS
    #########################################################
    # For an application that maintains its own tables through the dialect. Each builder renders
    # only when SUPPORTS_DATA_PLANE_STATEMENTS is set, and raises otherwise; the optional ones
    # (index, statistics) render None instead. The UPDATE and DELETE bodies
    # below are the form Postgres renders; the vendor-specific statements raise or render None here
    # and are overridden per dialect.

    def build_update_sql(self, update: UPDATE, add_semicolon: Optional[bool] = None) -> str:
        self._require_data_plane_statement_support("UPDATE")
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        return self._build_update_sql(update) + (";" if add_semicolon else "")

    def build_delete_sql(self, delete: DELETE, add_semicolon: Optional[bool] = None) -> str:
        self._require_data_plane_statement_support("DELETE")
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        return self._build_delete_sql(delete) + (";" if add_semicolon else "")

    def build_upsert_sql(self, upsert: UPSERT, add_semicolon: Optional[bool] = None) -> str:
        self._require_data_plane_statement_support("UPSERT")
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        return self._build_upsert_sql(upsert) + (";" if add_semicolon else "")

    def build_upsert_via_select_sql(
        self, upsert_via_select: UPSERT_VIA_SELECT, add_semicolon: Optional[bool] = None
    ) -> str:
        self._require_data_plane_statement_support("UPSERT_VIA_SELECT")
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        return self._build_upsert_via_select_sql(upsert_via_select) + (";" if add_semicolon else "")

    def build_create_index_sql(
        self, create_index: CREATE_INDEX_IF_NOT_EXISTS, add_semicolon: Optional[bool] = None
    ) -> Optional[str]:
        """The statement creating the index, or None when the dialect has no secondary indexes to
        create. An index is an optimisation, so a caller skips None instead of failing on it."""
        if not self.SUPPORTS_DATA_PLANE_STATEMENTS:
            return None
        create_index_sql: Optional[str] = self._build_create_index_sql(create_index)
        if create_index_sql is None:
            return None
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        return create_index_sql + (";" if add_semicolon else "")

    def build_analyze_table_sql(
        self, analyze_table: ANALYZE_TABLE, add_semicolon: Optional[bool] = None
    ) -> Optional[str]:
        """The statement refreshing the table's planner statistics, or None when the dialect has none
        to run. Statistics are an optimisation, never needed for a correct result, so a caller skips
        None instead of failing on it."""
        if not self.SUPPORTS_DATA_PLANE_STATEMENTS:
            return None
        analyze_table_sql: Optional[str] = self._build_analyze_table_sql(analyze_table)
        if analyze_table_sql is None:
            return None
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        return analyze_table_sql + (";" if add_semicolon else "")

    def build_create_schema_sql(
        self, create_schema: CREATE_SCHEMA_IF_NOT_EXISTS, add_semicolon: Optional[bool] = None
    ) -> str:
        self._require_data_plane_statement_support("CREATE_SCHEMA_IF_NOT_EXISTS")
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        return self._build_create_schema_sql(create_schema) + (";" if add_semicolon else "")

    def _require_data_plane_statement_support(self, node_name: str) -> None:
        if not self.SUPPORTS_DATA_PLANE_STATEMENTS:
            raise self._unsupported_sql_statement_error(node_name)

    def _unsupported_sql_statement_error(self, node_name: str) -> UnsupportedSqlStatementError:
        return UnsupportedSqlStatementError(f"{type(self).__name__} does not support {node_name}")

    def _build_update_sql(self, update: UPDATE) -> str:
        lines: list[str] = [
            f"UPDATE {self._build_statement_target_sql(update.fully_qualified_table_name, update.alias)}",
            f"SET {self._build_assignments_sql(update.assignments)}",
        ]
        if update.from_elements:
            lines.extend(self._build_statement_sources_sql_lines("FROM", update.from_elements))
        if update.where is not None:
            lines.extend(self._build_where_sql_lines([update.where]))
        return "\n".join(lines)

    def _build_delete_sql(self, delete: DELETE) -> str:
        lines: list[str] = [
            f"DELETE FROM {self._build_statement_target_sql(delete.fully_qualified_table_name, delete.alias)}"
        ]
        if delete.using_elements:
            lines.extend(self._build_statement_sources_sql_lines("USING", delete.using_elements))
        if delete.where is not None:
            lines.extend(self._build_where_sql_lines([delete.where]))
        return "\n".join(lines)

    def _build_upsert_sql(self, upsert: UPSERT) -> str:
        raise self._unsupported_sql_statement_error("UPSERT")

    def _build_upsert_via_select_sql(self, upsert_via_select: UPSERT_VIA_SELECT) -> str:
        raise self._unsupported_sql_statement_error("UPSERT_VIA_SELECT")

    def _build_create_index_sql(self, create_index: CREATE_INDEX_IF_NOT_EXISTS) -> Optional[str]:
        return None

    def _build_analyze_table_sql(self, analyze_table: ANALYZE_TABLE) -> Optional[str]:
        return None

    def _build_create_schema_sql(self, create_schema: CREATE_SCHEMA_IF_NOT_EXISTS) -> str:
        return self.create_schema_if_not_exists_sql(create_schema.prefixes, add_semicolon=False)

    def _build_source_column_sql(self, source_column: SOURCE_COLUMN) -> str:
        raise self._unsupported_sql_statement_error("SOURCE_COLUMN")

    def _build_statement_target_sql(self, fully_qualified_table_name: str, alias: Optional[str]) -> str:
        return f"{fully_qualified_table_name} {self._alias_format(alias)}" if alias else fully_qualified_table_name

    def _build_statement_sources_sql_lines(self, keyword: str, elements: list[FROM]) -> list[str]:
        """The further tables of an UPDATE (``FROM``) or a DELETE (``USING``), laid out as a SELECT's
        FROM clause: plain FROM elements comma-separated, each JOIN on its own line."""
        lines: list[str] = []
        line: str = f"{keyword} "
        continuation: str = " " * len(line)
        for index, element in enumerate(elements):
            if isinstance(element, (LEFT_INNER_JOIN, JOIN)):
                lines.append(line)
                line = f"{continuation}{self._build_join_part(element)}"
            else:
                if index > 0:
                    lines.append(f"{line},")
                    line = continuation
                line += self._build_from_part(element)
        lines.append(line)
        return lines

    def _build_assignments_sql(self, assignments: list[ASSIGNMENT]) -> str:
        return ", ".join(self._build_assignment_sql(assignment) for assignment in assignments)

    def _build_assignment_sql(self, assignment: ASSIGNMENT) -> str:
        column_name = assignment.column.name if isinstance(assignment.column, COLUMN) else assignment.column
        return f"{self.build_expression_sql(column_name)} = {self.build_expression_sql(assignment.value)}"

    def _build_index_columns_sql(self, columns: list[COLUMN | str]) -> str:
        column_names: list[str] = []
        for column in columns:
            column_name = column.name if isinstance(column, COLUMN) else column
            if not isinstance(column_name, str):
                raise ValueError(f"An index column must be named, got {column_name!r}")
            column_names.append(self._quote_column_for_create_table(column_name))
        return "(" + ", ".join(column_names) + ")"

    #########################################################
    # UNION
    #########################################################
    @deprecated(
        "Not fully supported for all datasources yet. Only tested/verified for Postgres and Redshift. Use with caution."
    )
    def build_union_sql(self, union: UNION | UNION_ALL, add_semicolon: Optional[bool] = None) -> str:
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        # TODO: add support for other datasources. Currently only tested/verified for Postgres.
        union_sql: str = "UNION ALL" if isinstance(union, UNION_ALL) else "UNION"
        return f"\n{union_sql}\n".join(
            [
                f"(\n{self.build_select_sql(select_element, add_semicolon=False)}\n)"
                for select_element in union.select_elements
            ]
        ) + (";" if add_semicolon else "")

    #########################################################
    # SELECT
    #########################################################

    # TODO: refactor this to use AST (`SELECT`) instead of a list of `select_elements`. See inherited overriden methods as well.
    def build_select_sql(self, select_elements: list, add_semicolon: Optional[bool] = None) -> str:
        add_semicolon = self.apply_default_add_semicolon(add_semicolon)
        statement_lines: list[str] = []
        statement_lines.extend(self._build_cte_sql_lines(select_elements))
        statement_lines.extend(self._build_select_sql_lines(select_elements))
        statement_lines.extend(self._build_into_sql_lines(select_elements))
        statement_lines.extend(self._build_from_sql_lines(select_elements))
        statement_lines.extend(self._build_where_sql_lines(select_elements))
        statement_lines.extend(self._build_group_by_sql_lines(select_elements))
        statement_lines.extend(self._build_pagination_lines(select_elements))
        return "\n".join(statement_lines) + (";" if add_semicolon else "")

    def _build_pagination_lines(self, select_elements: list) -> list[str]:
        """ORDER BY and the page window, in this dialect's clause order.

        The one contiguous suffix of ``build_select_sql`` whose ORDER differs between
        grammars; `OFFSET_BEFORE_LIMIT` flips the window pair, so a dialect never copies
        ``build_select_sql`` just to reorder it. Also the rendering of
        ``pagination_clause_sql``, which is why it must not read any non-pagination
        element.
        """
        lines: list[str] = list(self._build_order_by_lines(select_elements))
        window_lines = [self._build_limit_line(select_elements), self._build_offset_line(select_elements)]
        if self.OFFSET_BEFORE_LIMIT:
            window_lines.reverse()
        lines.extend(line for line in window_lines if line)
        return lines

    def _build_select_sql_lines(self, select_elements: list) -> list[str]:
        select_field_sqls: list[str] = []
        is_distinct: bool = False
        for select_element in select_elements:
            if isinstance(select_element, SELECT):
                if select_element.distinct:
                    is_distinct = True
                if isinstance(select_element.fields, str) or isinstance(select_element.fields, SqlExpression):
                    select_element.fields = [select_element.fields]
                for select_field in select_element.fields:
                    if isinstance(select_field, str):
                        select_field_sqls.append(self.quote_default(select_field))
                    elif isinstance(select_field, SqlExpression):
                        select_field_sqls.append(self.build_expression_sql(select_field))
                    else:
                        raise Exception(f"Invalid select field type: {select_field.__class__.__name__}")

        # Alternatively, concatenate all the fields on one line to reduce SQL statement length
        # return "SELECT " + (", ".join(select_fields_sql))
        # For now, we opt for SELECT statement readability...

        select_keyword: str = "SELECT DISTINCT" if is_distinct else "SELECT"
        select_sql_lines: list[str] = []
        for i in range(0, len(select_field_sqls)):
            if i == 0:
                sql_line = f"{select_keyword} {select_field_sqls[0]}"
            else:
                sql_line = f"       {select_field_sqls[i]}"
            # Append comma all lines except the last one
            if i < len(select_field_sqls) - 1:
                sql_line += ","
            select_sql_lines.append(sql_line)

        return select_sql_lines

    def _build_into_sql_lines(self, select_elements: list) -> list[str]:
        into_lines: list[str] = []
        for select_element in select_elements:
            if isinstance(select_element, INTO):
                into_lines.append(f"INTO {select_element.fully_qualified_table_name}")
        return into_lines

    def _build_cte(self, cte: CTE) -> str:
        if isinstance(cte.cte_query, list):
            sql_str: str = self.build_select_sql(cte.cte_query)
        elif isinstance(cte.cte_query, VALUES):
            sql_str: str = self.build_cte_values_sql(values=cte.cte_query, alias_columns=cte.alias_columns)
        elif isinstance(cte.cte_query, UNION):
            sql_str: str = self.build_union_sql(cte.cte_query, add_semicolon=False)
        elif isinstance(cte.cte_query, str):
            sql_str: str = indent(cte.cte_query, "  ").strip()
        else:
            raise ValueError(f"Unexpected cte_query type: {cte.cte_query.__class__.__name__}")
        sql_str = sql_str.rstrip(";")
        # Do not indent the query string! This could cause issues with multi-line text fields. sql_str = indent(sql_str, "  ")
        alias_columns_str: str = ""
        if cte.alias_columns and self.supports_cte_alias_columns():
            alias_columns_str = "(" + ", ".join([self._build_column_sql(column) for column in cte.alias_columns]) + ")"
        return f"{self.quote_default(cte.alias)}{alias_columns_str} AS (\n{sql_str}\n)"

    def supports_cte_alias_columns(self) -> bool:
        return True

    def _build_cte_sql_lines(self, select_elements: list) -> list[str]:
        cte_lines: list[str] = []
        for select_element in select_elements:
            if isinstance(select_element, WITH):
                cte_sql: list[str] = [self._build_cte(cte) for cte in select_element.cte_list]
                cte_sql = "WITH \n" + ",\n".join(cte_sql)
                cte_lines = cte_sql.split("\n")
        return cte_lines

    def build_expression_sql(self, expression: SqlExpression | str | Number) -> str:
        if isinstance(expression, str):
            return self.quote_default(expression)
        elif isinstance(expression, Number):
            return str(expression)
        elif isinstance(expression, COLUMN):
            return self._build_column_sql(expression)
        elif isinstance(expression, LITERAL):
            return self.literal(expression.value)
        elif isinstance(expression, RAW_SQL):
            return expression.value
        elif isinstance(expression, OR):
            return self._build_or_sql(expression)
        elif isinstance(expression, AND):
            return self._build_and_sql(expression)
        elif isinstance(expression, NOT):
            return self._build_not_sql(expression)
        elif isinstance(expression, LIKE) and expression.escape is not None:
            self._require_data_plane_statement_support("LIKE ESCAPE")
            return self._build_like_escape_sql(expression)
        elif isinstance(expression, Operator):
            return self._build_operator_sql(expression)
        elif isinstance(expression, COUNT):
            return self._build_count_sql(expression)
        elif isinstance(expression, SUM):
            return self._build_sum_sql(expression)
        elif isinstance(expression, CASE_WHEN):
            return self._build_case_when_sql(expression)
        elif isinstance(expression, TUPLE):
            return self._build_tuple_sql(expression)
        elif isinstance(expression, COMBINED_HASH):
            return self._build_combined_hash_sql(expression)
        elif isinstance(expression, CONCAT):
            return self._build_concat_sql(expression)
        elif isinstance(expression, CONCAT_WS):
            return self._build_concat_ws_sql(expression)
        elif isinstance(expression, STRING_HASH):
            return self._build_string_hash_sql(expression)
        elif isinstance(expression, IS_NULL):
            return self._build_is_null_sql(expression)
        elif isinstance(expression, IS_NOT_NULL):
            return self._build_is_not_null_sql(expression)
        elif isinstance(expression, REGEX_LIKE):
            return self._build_regex_like_sql(expression)
        elif isinstance(expression, LIKE):
            return self._build_like_sql(expression)
        elif isinstance(expression, IN):
            return self._build_in_sql(expression)
        elif isinstance(expression, IN_SELECT):
            return self._build_in_select_sql(expression)
        elif isinstance(expression, NOT_LIKE):
            return self._build_not_like_sql(expression)
        elif isinstance(expression, LOWER):
            return self._build_lower_sql(expression)
        elif isinstance(expression, LENGTH):
            return self._build_length_sql(expression)
        elif isinstance(expression, MAX):
            return self._build_max_sql(expression)
        elif isinstance(expression, MIN):
            return self._build_min_sql(expression)
        elif isinstance(expression, AVERAGE):
            return self._build_average_sql(expression)
        elif isinstance(expression, STDDEV_SAMP):
            return self._build_stddev_samp_sql(expression)
        elif isinstance(expression, VAR_SAMP):
            return self._build_var_samp_sql(expression)
        elif isinstance(expression, COALESCE):
            return self._build_coalesce_sql(expression)
        elif isinstance(expression, CAST):
            return self._build_cast_sql(expression)
        elif isinstance(expression, TIMESTAMP_COERCE):
            return self.sql_expr_timestamp_coerce(self.build_expression_sql(expression.expression))
        elif isinstance(expression, WINDOW_FUNCTION):
            return self._build_window_function_sql(expression)
        elif isinstance(expression, PERCENTILE_WITHIN_GROUP):
            return self._build_percentile_within_group_sql(expression)
        elif isinstance(expression, TIME_DELTA):
            return self._build_time_delta_sql(expression)
        elif isinstance(expression, ADD_INTERVAL):
            return self._build_add_interval_sql(expression)
        elif isinstance(expression, FUNCTION):
            return self._build_function_sql(expression)
        elif isinstance(expression, DISTINCT):
            return self._build_distinct_sql(expression)
        elif isinstance(expression, ALIAS):
            return f"{self.build_expression_sql(expression.expression)} AS {self.quote_default(expression.alias)}"
        elif isinstance(expression, SqlExpressionStr):
            return f"({expression.expression_str})"
        elif isinstance(expression, ORDINAL_POSITION):
            return self._build_ordinal_position_sql(expression)
        elif isinstance(expression, STAR):
            return self._build_star_sql(expression)
        elif isinstance(expression, EXISTS):
            return self._build_exists_sql(expression)
        elif isinstance(expression, RANDOM):
            return self._build_random_sql(expression)
        elif isinstance(expression, ASSIGNMENT):
            self._require_data_plane_statement_support("ASSIGNMENT")
            return self._build_assignment_sql(expression)
        elif isinstance(expression, SOURCE_COLUMN):
            self._require_data_plane_statement_support("SOURCE_COLUMN")
            return self._build_source_column_sql(expression)
        elif isinstance(expression, CURRENT_TIMESTAMP):
            return self._build_current_timestamp_sql(expression)
        elif isinstance(expression, NULLIF):
            return self._build_nullif_sql(expression)
        elif isinstance(expression, ABS):
            return self._build_abs_sql(expression)
        elif isinstance(expression, ARITHMETIC):
            return self._build_arithmetic_sql(expression)
        elif isinstance(expression, REGEXP_REPLACE):
            self._require_data_plane_statement_support("REGEXP_REPLACE")
            return self._build_regexp_replace_sql(expression)
        elif isinstance(expression, DATE_TRUNC):
            self._require_data_plane_statement_support("DATE_TRUNC")
            return self._build_date_trunc_sql(expression)
        elif isinstance(expression, TO_TIMEZONE):
            self._require_data_plane_statement_support("TO_TIMEZONE")
            return self._build_to_timezone_sql(expression)
        elif isinstance(expression, EPOCH_SECONDS):
            self._require_data_plane_statement_support("EPOCH_SECONDS")
            return self._build_epoch_seconds_sql(expression)
        elif isinstance(expression, TIMESTAMP_ISO_TEXT):
            self._require_data_plane_statement_support("TIMESTAMP_ISO_TEXT")
            return self._build_timestamp_iso_text_sql(expression)
        elif isinstance(expression, DATE_ISO_TEXT):
            self._require_data_plane_statement_support("DATE_ISO_TEXT")
            return self._build_date_iso_text_sql(expression)
        elif isinstance(expression, JSON_MERGE):
            self._require_data_plane_statement_support("JSON_MERGE")
            return self._build_json_merge_sql(expression)
        raise Exception(f"Invalid expression type {expression.__class__.__name__}")

    def _build_column_sql(self, column: COLUMN) -> str:
        table_alias_sql: str = f"{self.quote_default(column.table_alias)}." if column.table_alias else ""
        column_sql: str = self.build_expression_sql(
            column.name
        )  # If column.name is a SqlExpression, it will be compiled; if a string, it will be quoted
        return f"{table_alias_sql}{column_sql}"

    def _build_or_sql(self, or_expr: OR) -> str:
        if isinstance(or_expr.clauses, list) and len(or_expr.clauses) == 1:
            return self.build_expression_sql(or_expr.clauses[0])
        if isinstance(or_expr.clauses, str) or isinstance(or_expr.clauses, SqlExpression):
            return self.build_expression_sql(or_expr.clauses)
        or_clauses_sql: str = " OR ".join(self.build_expression_sql(or_clause) for or_clause in or_expr.clauses)
        return f"({or_clauses_sql})"

    def _build_not_sql(self, not_expr: NOT) -> str:
        expr_sql: str = self.build_expression_sql(not_expr.expression)
        return f"NOT({expr_sql})"

    def _build_and_sql(self, and_expr: AND) -> str:
        if isinstance(and_expr.clauses, list) and len(and_expr.clauses) == 1:
            return self.build_expression_sql(and_expr.clauses[0])
        if isinstance(and_expr.clauses, str) or isinstance(and_expr.clauses, SqlExpression):
            return self.build_expression_sql(and_expr.clauses)
        return " AND ".join(self.build_expression_sql(and_clause) for and_clause in and_expr.clauses)

    def _get_dummy_table_for_select_without_from(self) -> Optional[str]:
        """The one-row dummy table a SELECT without a FROM clause sits on, or ``None``.

        Most engines accept ``SELECT 1`` as it stands and inherit ``None``. Some do not,
        and answer with their own one-row table instead; ``_build_from_sql_lines`` then
        renders ``FROM <table>`` in the FROM slot of every such SELECT the base composes.

        A hook rather than a class constant because the answer can depend on the server:
        an engine may accept a SELECT without FROM only from a certain version on.
        """
        return None

    def _build_from_sql_lines(self, select_elements: list) -> list[str]:
        sql_lines: list[str] = []
        # This method formats with newlines and indentation.
        # Alternatively, concatenate all the fields on one line to reduce SQL statement length
        # return "SELECT " + (", ".join(select_fields_sql))
        # For now, we opt for SELECT statement readability...

        from_elements: list[FROM] = [
            select_element for select_element in select_elements if isinstance(select_element, FROM)
        ]

        if not from_elements:
            # A SELECT with no FROM element. On a dialect that rejects one, substitute its
            # one-row table; the clause is rendered here, in the base composition, so it lands
            # in the FROM slot whatever else the statement carries.
            dummy_table: Optional[str] = self._get_dummy_table_for_select_without_from()
            if dummy_table and any(isinstance(select_element, SELECT) for select_element in select_elements):
                return [f"FROM {dummy_table}"]
            # Otherwise no FROM element means no FROM line: a clause-only element list (the
            # trailing pagination of `pagination_statements`) must render without a dangling
            # "FROM ", and it is not a SELECT that needs a table to sit on either.
            return []

        from_sql_line: str = "FROM "
        for from_element in from_elements:
            if type(from_element) == FROM:
                if from_element is not from_elements[0]:
                    sql_lines.append(f"{from_sql_line},")
                    from_sql_line = "     "
                from_sql_line += self._build_from_part(from_element)
            elif isinstance(from_element, LEFT_INNER_JOIN) or isinstance(from_element, JOIN):
                sql_lines.append(from_sql_line)
                from_sql_line = f"     {self._build_join_part(from_element)}"

        sql_lines.append(from_sql_line)
        return sql_lines

    def get_from_name_from_qualified_name(self, qualified_name: str) -> str:
        # FROM in the current AST will always quote the table name. So we need to check it, and remove the first and last quote characters if they exist.
        # The result still holds the quotes between the parts ('db"."schema"."table'), so it is marked: quote_default
        # puts the outer pair back and must not escape what is already quoted.
        return UnwrappedQualifiedName(qualified_name[1:-1]) if self.is_quoted(qualified_name) else qualified_name

    def convert_fully_qualified_object_name_to_sql_qualified_name(
        self, fully_qualified_object_name: FullyQualifiedObjectName
    ) -> str:
        return ".".join(
            [
                self.quote_default(name_part)
                for name_part in [
                    fully_qualified_object_name.database_name,
                    fully_qualified_object_name.schema_name,
                    fully_qualified_object_name.get_object_name(),
                ]
                if isinstance(name_part, str)
            ]
        )

    def _alias_format(self, alias: str) -> str:
        return f"AS {self.quote_default(alias)}"

    def _build_from_part(self, from_part: FROM) -> str:
        # "fully".qualified"."tablename" [AS "table_alias"]

        from_parts: list[str] = [
            self.qualify_dataset_name(dataset_prefix=from_part.table_prefix, dataset_name=from_part.table_name)
        ]

        if from_part.sampler_type is not None and isinstance(from_part.sample_size, Number):
            from_parts.append(self._build_sample_sql(from_part.sampler_type, from_part.sample_size))

        if isinstance(from_part.alias, str):
            from_parts.append(self._alias_format(from_part.alias))

        return " ".join(from_parts)

    def _build_join_part(self, join: LEFT_INNER_JOIN | JOIN) -> str:
        # [INNER JOIN] "fully".qualified"."tablename" [AS "table_alias"] [ON join_condition]

        from_parts: list[str] = []

        if isinstance(join, LEFT_INNER_JOIN):
            from_parts.append("LEFT JOIN")
        if isinstance(join, JOIN):
            from_parts.append("JOIN")

        from_parts.append(self.qualify_dataset_name(dataset_prefix=join.table_prefix, dataset_name=join.table_name))

        if isinstance(join.alias, str):
            from_parts.append(self._alias_format(join.alias))

        if isinstance(join, LEFT_INNER_JOIN) or isinstance(join, JOIN):
            from_parts.append(f"ON {self.build_expression_sql(join.on_condition)}")

        return " ".join(from_parts)

    def _build_operator_sql(self, operator: Operator) -> str:
        operators: dict[type, str] = {
            EQ: "=",
            NEQ: "!=",
            LT: "<",
            LTE: "<=",
            GT: ">",
            GTE: ">=",
            LIKE: "like",
        }
        operator_sql: str = operators[type(operator)]
        return f"{self.build_expression_sql(operator.left)} {operator_sql} {self.build_expression_sql(operator.right)}"

    def _build_where_sql_lines(self, select_elements: list) -> list[str]:
        and_expressions: list[SqlExpression] = []
        for select_element in select_elements:
            if isinstance(select_element, WHERE):
                and_expressions.append(select_element.condition)
            elif isinstance(select_element, AND):
                and_expressions.extend(select_element._get_clauses_as_list())

        where_parts: list[str] = [self.build_expression_sql(and_expression) for and_expression in and_expressions]

        where_sql_lines: list[str] = []
        for i in range(0, len(where_parts)):
            if i == 0:
                sql_line = f"WHERE {where_parts[0]}"
            else:
                sql_line = f"  AND {where_parts[i]}"
            where_sql_lines.append(sql_line)
        return where_sql_lines

    def _build_group_by_sql_lines(self, select_elements: list) -> list[str]:
        group_by_field_sqls: list[str] = []
        for select_element in select_elements:
            if isinstance(select_element, GROUP_BY):
                if isinstance(select_element.fields, str) or isinstance(select_element.fields, SqlExpression):
                    select_element.fields = [select_element.fields]
                group_by_field_sqls.extend(
                    [self.build_expression_sql(select_field) for select_field in select_element.fields]
                )
        sql_lines: list[str] = []
        if group_by_field_sqls:
            group_by_fields_str: str = ", ".join(group_by_field_sqls)
            sql_lines.append(f"GROUP BY {group_by_fields_str}")
        return sql_lines

    def _build_function_sql(self, function: FUNCTION) -> str:
        args: list[SqlExpression | str] = [function.args] if not isinstance(function.args, list) else function.args
        args_sqls: list[str] = [self.build_expression_sql(arg) for arg in args]
        if function.name in ["+", "-", "/", "*"]:
            operators: str = f" {function.name} ".join(args_sqls)
            return f"({operators})"
        else:
            args_list_sql: str = ", ".join(args_sqls)
            return f"{function.name}({args_list_sql})"

    def _build_window_function_sql(self, wf: WINDOW_FUNCTION) -> str:
        args: list[SqlExpression | str] = wf.args if isinstance(wf.args, list) else [wf.args]
        args_list_sql: str = ", ".join(self.build_expression_sql(arg) for arg in args)
        over_clauses: list[str] = []
        if wf.partition_by:
            partition_sqls = ", ".join(self._build_column_sql(col) for col in wf.partition_by)
            over_clauses.append(f"PARTITION BY {partition_sqls}")
        if wf.order_by:
            order_by_parts: list[str] = []
            for ob in wf.order_by:
                direction: str = " ASC" if isinstance(ob, ORDER_BY_ASC) else " DESC"
                order_by_parts.append(f"{self.build_expression_sql(ob.expression)}{direction}")
            over_clauses.append(f"ORDER BY {', '.join(order_by_parts)}")
        over_sql: str = " ".join(over_clauses)
        return f"{wf.name}({args_list_sql}) OVER ({over_sql})"

    def supports_percentiles_with_other_distinct_aggregates(self) -> bool:
        """Whether percentile aggregates (PERCENTILE_CONT/DISC, MEDIAN) can
        share one SELECT with other DISTINCT aggregates. Redshift refuses the
        combination; consumers batch percentile aggregates separately there."""
        return True

    def supports_percentile_within_group(self) -> bool:
        """False when the engine has no percentile aggregate at all — exact or
        approximate (Synapse). Consumers skip the Q1/median/Q3 metrics instead
        of rendering PERCENTILE_WITHIN_GROUP.
        """
        return True

    def _build_percentile_within_group_sql(self, percentile_within_group: PERCENTILE_WITHIN_GROUP) -> str:
        """Ordered-set aggregate; valid on postgres/duckdb/snowflake. BigQuery
        overrides with APPROX_QUANTILES."""
        expression_sql: str = self.build_expression_sql(percentile_within_group.expression)
        return f"PERCENTILE_DISC({percentile_within_group.percentile}) WITHIN GROUP (ORDER BY {expression_sql})"

    def _build_time_delta_sql(self, time_delta: TIME_DELTA) -> str:
        """Time between two timestamps in buckets of ``count`` ``unit``s.

        Epoch-floor form, valid on postgres/duckdb and unit-safe because every
        supported unit is fixed-length. Snowflake and BigQuery override.
        """
        from soda_core.common.sql_ast import seconds_per_time_bucket

        start_sql: str = self.build_expression_sql(time_delta.start)
        end_sql: str = self.build_expression_sql(time_delta.end)
        seconds: int = seconds_per_time_bucket(time_delta.unit, time_delta.count)
        return f"FLOOR(EXTRACT(EPOCH FROM {end_sql} - {start_sql}) / {seconds})"

    def _build_add_interval_sql(self, add_interval: ADD_INTERVAL) -> str:
        """Add ``count_expression`` intervals of one ``unit`` to a timestamp.

        NOTE: no parens are added around the count — the count expression's
        own rendering provides them (SqlExpressionStr renders ``(...)``).
        """
        timestamp_sql: str = self.build_expression_sql(add_interval.timestamp)
        count_sql: str = self.build_expression_sql(add_interval.count_expression)
        return f"{timestamp_sql} + INTERVAL '1 {add_interval.unit}' * {count_sql}"

    def _build_star_sql(self, star: STAR) -> str:
        if star.alias:
            return f"{self.quote_default(star.alias)}.*"
        else:
            return "*"

    def _build_count_sql(self, count: COUNT) -> str:
        return f"COUNT({self.build_expression_sql(count.expression)})"

    def _build_distinct_sql(self, distinct: DISTINCT) -> str:
        expressions: list[SqlExpression] = (
            distinct.expression if isinstance(distinct.expression, list) else [distinct.expression]
        )
        field_expression_str = ", ".join([self.build_expression_sql(e) for e in expressions])
        return f"DISTINCT({field_expression_str})"

    def _build_sum_sql(self, sum: SUM) -> str:
        return f"SUM({self.build_expression_sql(sum.expression)})"

    def _build_is_null_sql(self, is_null: IS_NULL) -> str:
        return f"{self.build_expression_sql(is_null.expression)} IS NULL"

    def _build_is_not_null_sql(self, is_null: IS_NOT_NULL) -> str:
        return f"{self.build_expression_sql(is_null.expression)} IS NOT NULL"

    def _build_in_sql(self, in_: IN) -> str:
        list_expressions: str = ", ".join([self.build_expression_sql(element) for element in in_.list_expression])
        return f"{self.build_expression_sql(in_.expression)} IN ({list_expressions})"

    def _build_in_select_sql(self, in_select: IN_SELECT) -> str:
        nested_select: str = self.build_select_sql(
            select_elements=in_select.nested_select_elements, add_semicolon=False
        )
        nested_select: str = indent(nested_select, "    ")
        return f"{self.build_expression_sql(in_select.expression)} IN (\n{nested_select})"

    def _build_like_sql(self, like: LIKE) -> str:
        return f"{self.build_expression_sql(like.left)} LIKE {self.build_expression_sql(like.right)}"

    def _build_like_escape_sql(self, like: LIKE) -> str:
        return f"{self._build_operator_sql(like)} ESCAPE {self.literal_string(like.escape)}"

    def _build_exists_sql(self, exists: EXISTS) -> str:
        nested_select: str = self.build_select_sql(select_elements=exists.nested_select_elements, add_semicolon=False)
        nested_select: str = indent(nested_select, "    ")
        return f"EXISTS (\n{nested_select})"

    def _build_not_like_sql(self, not_like: NOT_LIKE) -> str:
        return f"{self.build_expression_sql(not_like.left)} NOT LIKE {self.build_expression_sql(not_like.right)}"

    @final
    def _build_regex_like_sql(self, matches: REGEX_LIKE) -> str:
        """Renders REGEX_LIKE. Final on purpose -- override the two seams below.

        REGEX_LIKE.regex_pattern is a bare str rather than an expression node, so
        unlike LIKE -- whose pattern is a LITERAL and is escaped by the expression
        renderer in every dialect for free -- nothing escapes it unless this method
        does. Six dialects each hand-quoted it and five got it wrong (SCS-1413).

        Escaping therefore happens here, once, and cannot be skipped: a dialect that
        needs different syntax overrides _regex_like_sql, and one that needs the
        pattern text itself rewritten overrides _rewrite_regex_pattern, which runs
        before the escaping rather than instead of it.
        """
        expression: str = self.build_expression_sql(matches.expression)
        pattern: str = self.literal_string(self._rewrite_regex_pattern(matches.regex_pattern))
        return self._regex_like_sql(expression, pattern)

    def _rewrite_regex_pattern(self, regex_pattern: str) -> str:
        """Adapt the pattern text to what this engine's matcher understands.

        Runs on the raw pattern, before it is escaped as a literal. Return it
        unchanged unless the engine needs a different dialect of regex -- sqlserver
        expands `a-z` / `A-Z` and wraps the pattern for PATINDEX here.
        """
        return regex_pattern

    def _regex_like_sql(self, expression: str, pattern: str) -> str:
        """Per-dialect regex syntax. `pattern` arrives already escaped as a string
        literal, quotes and all -- do not re-quote it.

        Override for a different function name or operator. Three shapes are in use:
        a function call (base, duckdb's REGEXP_MATCHES, bigquery's REGEXP_CONTAINS),
        an infix operator (postgres and redshift's `~`), and a whole-predicate
        rewrite (sqlserver's PATINDEX(...) > 0, and soda-extensions' db2z, which
        binds the pattern into an XQuery fn:matches). A dialect needing a
        non-standard literal form does not belong here -- that is what its own
        literal_string() override is for, as bigquery's triple-quoted form shows.
        """
        return f"REGEXP_LIKE({expression}, {pattern})"

    def _build_lower_sql(self, lower: LOWER) -> str:
        return f"LOWER({self.build_expression_sql(lower.expression)})"

    def _build_length_sql(self, length: LENGTH) -> str:
        return f"LENGTH({self.build_expression_sql(length.expression)})"

    def _build_max_sql(self, max: MAX) -> str:
        return f"MAX({self.build_expression_sql(max.expression)})"

    def _build_min_sql(self, min: MIN) -> str:
        return f"MIN({self.build_expression_sql(min.expression)})"

    def _build_average_sql(self, average: AVERAGE) -> str:
        return f"AVG({self.build_expression_sql(average.expression)})"

    def _build_stddev_samp_sql(self, stddev_samp: STDDEV_SAMP) -> str:
        """Sample standard deviation; the T-SQL family overrides with STDEV
        (STDDEV_SAMP is not a recognized function there)."""
        return f"STDDEV_SAMP({self.build_expression_sql(stddev_samp.expression)})"

    def _build_var_samp_sql(self, var_samp: VAR_SAMP) -> str:
        """Sample variance; the T-SQL family overrides with VAR."""
        return f"VAR_SAMP({self.build_expression_sql(var_samp.expression)})"

    def _build_coalesce_sql(self, coalesce: COALESCE) -> str:
        args: str = ", ".join([self.build_expression_sql(expression) for expression in coalesce.args])
        return f"COALESCE({args})"

    def _build_cast_sql(self, cast: CAST) -> str:
        to_type_text: str = (
            self.get_data_source_data_type_name_for_soda_data_type_name(cast.to_type)
            if isinstance(cast.to_type, SodaDataTypeName)
            else cast.to_type
        )
        return f"CAST({self.build_expression_sql(cast.expression)} AS {to_type_text})"

    def _build_case_when_sql(self, case_when: CASE_WHEN) -> str:
        return (
            f"CASE WHEN {self.build_expression_sql(case_when.condition)} "
            + f"THEN {self.build_expression_sql(case_when.if_expression)} "
            + (f"ELSE {self.build_expression_sql(case_when.else_expression)} " if case_when.else_expression else "")
            + "END"
        )

    def _build_current_timestamp_sql(self, current_timestamp: CURRENT_TIMESTAMP) -> str:
        return "CURRENT_TIMESTAMP"

    def _build_nullif_sql(self, nullif: NULLIF) -> str:
        return f"NULLIF({self.build_expression_sql(nullif.left)}, {self.build_expression_sql(nullif.right)})"

    def _build_abs_sql(self, abs_: ABS) -> str:
        return f"ABS({self.build_expression_sql(abs_.expression)})"

    def _build_arithmetic_sql(self, arithmetic: ARITHMETIC) -> str:
        left_sql: str = self.build_expression_sql(arithmetic.left)
        right_sql: str = self.build_expression_sql(arithmetic.right)
        return f"({left_sql} {arithmetic.operator} {right_sql})"

    # The dialect-specific expressions: a data source that supports one overrides its hook.

    def _build_regexp_replace_sql(self, regexp_replace: REGEXP_REPLACE) -> str:
        raise self._unsupported_sql_statement_error("REGEXP_REPLACE")

    def _build_date_trunc_sql(self, date_trunc: DATE_TRUNC) -> str:
        raise self._unsupported_sql_statement_error("DATE_TRUNC")

    def _build_to_timezone_sql(self, to_timezone: TO_TIMEZONE) -> str:
        raise self._unsupported_sql_statement_error("TO_TIMEZONE")

    def _build_epoch_seconds_sql(self, epoch_seconds: EPOCH_SECONDS) -> str:
        raise self._unsupported_sql_statement_error("EPOCH_SECONDS")

    def _build_timestamp_iso_text_sql(self, timestamp_iso_text: TIMESTAMP_ISO_TEXT) -> str:
        raise self._unsupported_sql_statement_error("TIMESTAMP_ISO_TEXT")

    def _build_date_iso_text_sql(self, date_iso_text: DATE_ISO_TEXT) -> str:
        raise self._unsupported_sql_statement_error("DATE_ISO_TEXT")

    def _build_json_merge_sql(self, json_merge: JSON_MERGE) -> str:
        raise self._unsupported_sql_statement_error("JSON_MERGE")

    def _build_order_by_lines(self, select_elements: list) -> list[str]:
        order_by_clauses: list[str] = []
        for select_element in select_elements:
            if isinstance(select_element, ORDER_BY_ASC) or isinstance(select_element, ORDER_BY_DESC):
                expression = select_element.expression
                direction: str = " ASC" if isinstance(select_element, ORDER_BY_ASC) else " DESC"
                order_by_clauses.append(f"{self.build_expression_sql(expression)}{direction}")
        if order_by_clauses:
            order_by_text: str = ", ".join(order_by_clauses)
            return [f"ORDER BY {order_by_text}"]
        else:
            return []

    def _build_limit_line(self, select_elements: list) -> Optional[str]:
        for select_element in select_elements:
            if isinstance(select_element, LIMIT):
                return self._build_limit_sql(select_element)

        return None

    def _build_offset_line(self, select_elements: list) -> Optional[str]:
        for select_element in select_elements:
            if isinstance(select_element, OFFSET):
                return self._build_offset_sql(select_element)

        return None

    def _build_ordinal_position_sql(self, ordinal_position: ORDINAL_POSITION) -> str:
        return "ORDINAL_POSITION"

    def _build_limit_sql(self, limit_element: LIMIT) -> str:
        return f"LIMIT {limit_element.limit}"

    def _build_offset_sql(self, offset_element: OFFSET) -> str:
        return f"OFFSET {offset_element.offset}"

    def supports_function(self, function: str) -> bool:
        return function in [
            "avg",
            "avg_length",
            "max",
            "min",
            "max_length",
            "min_length",
            "sum",
            "avglength",
            "maxlength",
            "minlength",
        ]

    def get_function_expression(self, function: str, arg: SqlExpression) -> SqlExpression:
        if function in ["avglength", "avg_length"]:
            return AVERAGE(LENGTH(arg))
        elif function in ["maxlength", "max_length"]:
            return MAX(LENGTH(arg))
        elif function in ["minlength", "min_length"]:
            return MIN(LENGTH(arg))
        elif function == "max":
            return MAX(arg)
        elif function == "min":
            return MIN(arg)
        elif function == "avg":
            return AVERAGE(arg)
        elif function == "sum":
            return SUM(arg)
        return FUNCTION(name=function, args=[arg])

    def _build_tuple_sql(self, tuple: TUPLE) -> str:
        elements: str = ", ".join(self.build_expression_sql(e) for e in tuple.expressions)
        return f"({elements})"

    def get_soda_null_string_value(self) -> str:
        return "__SODA_NULL__"

    def _build_concat_sql(self, concat: CONCAT) -> str:
        elements: str = ", ".join(self.build_expression_sql(e) for e in concat.expressions)
        return f"CONCAT({elements})"

    def _build_concat_ws_sql(self, concat_ws: CONCAT_WS) -> str:
        elements: str = ", ".join(self.build_expression_sql(e) for e in concat_ws.expressions)
        return f"CONCAT_WS({concat_ws.separator}, {elements})"

    def _build_string_hash_sql(self, string_hash: STRING_HASH) -> str:
        return f"MD5({self.build_expression_sql(string_hash.expression)})"

    def _build_combined_hash_sql(self, combined_hash: COMBINED_HASH) -> str:
        """Convert a set of columns into a unique hashed string which can be used as a key."""
        operands: list[SqlExpression] = [
            self._build_hash_operand(expression, combined_hash.comparison_mode)
            for expression in combined_hash.expressions
        ]
        joined: SqlExpression = operands[0] if len(operands) == 1 else CONCAT_WS(separator="'||'", expressions=operands)
        return self.build_expression_sql(STRING_HASH(joined))

    def _build_hash_operand(self, expression: SqlExpression | str, comparison_mode: ComparisonMode) -> SqlExpression:
        """One operand of a combined hash: its value as text, or the NULL sentinel.

        ``"database-equality"`` asks for values the data source's own equality considers equal to
        hash alike, so that a duplicate check's failed-row groups match the verdict it reported.
        Ignored here: the base rendering is byte-exact, which is what ``__soda_row_id`` needs and
        what a case-sensitive source answers anyway. A dialect whose source folds case or accents
        overrides this to honour it. Note the SQL Server family folds by default and does not
        override, so its multi-column duplicate checks group byte-exactly while their single-column
        counterparts follow the collation.
        """
        return COALESCE(
            [CAST(expression, to_type=self._hash_operand_text_type()), LITERAL(self.get_soda_null_string_value())]
        )

    def _hash_operand_text_type(self) -> SodaDataTypeName | str:
        """The type a hash operand is cast to. It must hold every value of any column whole."""
        return SodaDataTypeName.VARCHAR

    def _build_sample_sql(self, sampler_type: SamplerType, sample_size: Number) -> str:
        raise NotImplementedError("Sampling not implemented for this dialect")

    def supports_sampler(self, sampler_type: SamplerType) -> bool:
        """Checks if the given sampler type is supported by this data source."""
        return False

    def supports_row_sampling(self) -> bool:
        """Whether this dialect can honor a row-sampling request AT ALL (any sampler type).

        A plain method (not a @property), consistent with the rest of the ``supports_*`` family
        (``supports_sampler``, ``supports_percentile_within_group``, …) so a subclass override that
        follows that convention can't silently shadow it. Consumed by soda-reconciliation's sampling
        fail-loud guard. Distinct from :meth:`supports_sampler`, which answers per-sampler-type and
        returns False for types a SQL source doesn't render via TABLESAMPLE even though it still
        applies the sample another way. Defaults to True so every existing SQL data source is
        unaffected; a source whose query language cannot express any row sample (e.g. Salesforce/SOQL)
        overrides this to False.
        """
        return True

    def _build_random_sql(self, random: RANDOM) -> str:
        return "RANDOM()"

    def information_schema_namespace_elements(self, data_source_namespace: DataSourceNamespace) -> list[str]:
        """
        The prefixes / namespace of the information schema for a given dataset prefix / namespace
        """
        database_name: str | None = data_source_namespace.get_database_for_metadata_query()
        if database_name:
            return [database_name, self.schema_information_schema()]
        else:
            return [self.schema_information_schema()]

    def schema_information_schema(self) -> str | None:
        """
        Name of the schema that has the metadata
        """
        return self.default_casify("information_schema")

    def table_tables(self) -> str:
        """
        Name of the table that has the table information in the metadata
        """
        return self.default_casify("tables")

    def table_columns(self) -> str:
        """
        Name of the table that has the columns information in the metadata.
        Purpose of this method is to allow specific data source to override.
        """
        return self.default_casify("columns")

    def table_schemata(self) -> str:
        """
        Name of the table that has the schema information in the metadata.
        Purpose of this method is to allow specific data source to override.
        """
        return self.default_casify("schemata")

    def column_schemata_catalog_name(self) -> str:
        """
        Name of the column that has the database/catalog information in the schemata metadata table.
        Purpose of this method is to allow specific data source to override.
        """
        return self.default_casify("catalog_name")

    def column_schema_name(self) -> str:
        """
        Name of the column that has the schema name in the schemata metadata table.
        Purpose of this method is to allow specific data source to override.
        """
        return self.default_casify("schema_name")

    def column_table_catalog(self) -> str:
        """
        Name of the column that has the database information in the tables metadata table
        """
        return self.default_casify("table_catalog")

    def column_table_schema(self) -> str:
        """
        Name of the column that has the schema information in the tables metadata table
        """
        return self.default_casify("table_schema")

    def column_table_name(self) -> str:
        """
        Name of the column that has the table name in the tables metadata table
        """
        return self.default_casify("table_name")

    def column_table_type(self) -> str:
        """
        Name of the column that has the table type in the tables metadata table
        """
        return self.default_casify("table_type")

    def convert_table_type_to_enum(self, table_type: str) -> TableType:
        # "TABLE" is what Dremio (and other FlightSQL sources) report for a physical dataset,
        # where the SQL standard information_schema says "BASE TABLE".
        if table_type in ("BASE TABLE", "TABLE"):
            return TableType.TABLE
        elif table_type == "VIEW":
            return TableType.VIEW
        elif table_type == "MATERIALIZED VIEW":
            return TableType.MATERIALIZED_VIEW
        else:
            # Default to TABLE if the table type is not recognized (so we're backwards compatible with existing code)
            self._warn_unmapped_table_type_once(table_type)
            return TableType.TABLE

    def _warn_unmapped_table_type_once(self, table_type: str) -> None:
        """
        Warn at most once per distinct unmapped type.

        convert_table_type_to_enum runs once per metadata row, so warning per call turns an
        unmapped type on a large data source into one log line per table.
        """
        if table_type in self._warned_table_types:
            return
        self._warned_table_types.add(table_type)
        logger.warning(f"Unmapped table type: {table_type}, defaulting to TABLE")

    def column_column_name(self) -> str:
        """
        Name of the column that has the column name in the tables metadata table.
        Purpose of this method is to allow specific data source to override.
        """
        return self.default_casify("column_name")

    def column_data_type(self) -> str:
        """
        Name of the column that has the data type in the columns metadata table.
        Purpose of this method is to allow specific data source to override.
        """
        return self.default_casify("data_type")

    def column_data_type_max_length(self) -> Optional[str]:
        """
        Name or definition of the column that has the max data type length in the columns metadata table.
        Purpose of this method is to allow specific data source to override.
        """
        return self.default_casify("character_maximum_length")

    def supports_data_type_character_maximum_length(self) -> bool:
        return True

    def column_data_type_numeric_precision(self) -> Optional[str]:
        """
        Name or definition of the column that has the max data type length in the columns metadata table.
        Purpose of this method is to allow specific data source to override.
        """
        return self.default_casify("numeric_precision")

    def supports_data_type_numeric_precision(self) -> bool:
        return True

    def column_data_type_numeric_scale(self) -> Optional[str]:
        """
        Name or definition of the column that has the max data type length in the columns metadata table.
        Purpose of this method is to allow specific data source to override.
        """
        return self.default_casify("numeric_scale")

    def supports_data_type_numeric_scale(self) -> bool:
        return True

    def column_data_type_datetime_precision(self) -> Optional[str]:
        """
        Name or definition of the column that has the max data type length in the columns metadata table.
        Purpose of this method is to allow specific data source to override.
        """
        return self.default_casify("datetime_precision")

    def supports_data_type_datetime_precision(self) -> bool:
        return True

    def supports_datetime_microseconds(self) -> bool:
        return True

    def supports_primary_keys(self) -> bool:
        """True if this data source can introspect PRIMARY KEY constraints; opt-in per data source."""
        return False

    def default_casify(self, identifier: str) -> str:
        return identifier

    def metadata_casify(self, identifier: str) -> str:
        """Define case for metadata identifiers if needed."""
        return identifier

    def create_table_casify_qualified_name(self, qualified_name: str) -> str:
        # For data sources that default to a specific case for the table name (e.g. Snowflake prefers uppercase), this method can be overridden to casify the qualified table name.
        return qualified_name  # By default, we don't casify the qualified table name when creating a table as these are quoted

    # Very lightweight dialect-specific interpretation of dataset prefixes.
    def get_database_prefix_index(self) -> int | None:
        return 0

    # Very lightweight dialect-specific interpretation of dataset prefixes.
    def get_schema_prefix_index(self) -> int | None:
        return 1

    def schema_name_to_dataset_prefixes(self, schema_name: str) -> list[str]:
        """The DQN prefix segments for a schema name as the metadata queries report it.

        One segment by default. A data source whose metadata reports a nested path as one
        string (e.g. Dremio's dotted folder path) splits it, so that each level of the
        hierarchy becomes its own DQN segment.

        A DQN that discovery builds with this must resolve back to the same schema through extract_schema_from_prefix,
        so a dialect that changes how the schema is split also changes how it is read back.
        """
        return [schema_name]

    def extract_database_from_prefix(self, prefixes: list[str]) -> str | None:
        database_index: int | None = self.get_database_prefix_index()
        if database_index is None:
            return None
        prefixes = self._normalize_dataset_prefix(prefixes)
        return prefixes[database_index] if database_index < len(prefixes) else None

    def extract_schema_from_prefix(self, prefixes: list[str]) -> str | None:
        schema_index: int | None = self.get_schema_prefix_index()
        if schema_index is None:
            return None
        prefixes = self._normalize_dataset_prefix(prefixes)
        return prefixes[schema_index] if schema_index < len(prefixes) else None

    def is_system_schema(self, schema_name: str) -> bool:
        """Check if the schema is a data source internal/system schema.

        Objects in system schemas are excluded from discovery. Dialects
        override this to add their data source specific system schemas.
        """
        return schema_name.lower() == "information_schema"

    def is_system_table_name(self, table_name: str) -> bool:
        """Check if the object name marks a data source internal/system object.

        Complements is_system_schema for internal objects that a data source creates
        inside regular schemas (e.g. Databricks' ``__materialization_mat_*`` metric-view
        materializations), where a schema-level rule cannot catch them. Such objects are
        excluded from discovery, whatever their object type.
        """
        return False

    def sql_expr_timestamp_with_tz_literal(self, datetime_in_iso8601: str) -> str:
        """Convert to a SQL representation of a timestamp with timezone.

        By default this will return the standard SQL timestamp representation but may be overridden.
        We may wish to add some logic to detect timezones in datetime and return the appropriate representation.
        For now it's up to the user to decide which representation to use.
        """
        return self.sql_expr_timestamp_literal(datetime_in_iso8601)

    def sql_expr_timestamp_literal(self, datetime_in_iso8601: str) -> str:
        return f"timestamp '{datetime_in_iso8601}'"

    def sql_expr_timestamp_truncate_day(self, timestamp_literal: str) -> str:
        return f"date_trunc('day', {timestamp_literal})"

    def sql_expr_timestamp_add_day(self, timestamp_literal: str) -> str:
        return f"{timestamp_literal} + interval '1 day'"

    def quote_column(self, column_name: str) -> str:
        return self.quote_default(column_name)

    def format_metadata_data_type(self, data_type: str) -> str:
        """Allows processing data type string result from metadata column query if needed (Oracle uses this)."""
        return data_type

    def get_large_numeric_cast_type_name(self) -> Optional[str]:
        """Native type name to CAST aggregate arguments (AVG/SUM/VAR_SAMP/STDDEV_SAMP)
        to, or None when the engine needs no cast.

        A raw native name, not SodaDataTypeName: e.g. Snowflake needs "FLOAT", which
        its canonical DECIMAL mapping cannot express.
        """
        return None

    def sql_expr_timestamp_coerce(self, expr: str) -> str:
        """Wrap *expr* so it compares as a timestamp against string window-bound literals.

        Base: identity — most engines coerce ISO-8601 string literals against their
        temporal column types themselves. See BigQuerySqlDialect for the exception.
        """
        return expr

    def sql_expr_is_not_nan(self, expr: str) -> Optional[str]:
        """NaN-exclusion predicate for float aggregates, or None when the
        engine needs no filter (base). Spark/Databricks store IEEE NaN in
        float/double columns and propagate it into aggregate results, so they
        return ``NOT ISNAN({expr})``.
        """
        return None

    def supports_regex_advanced(self) -> bool:
        return True  # Default to true, but specific dialects can override to false

    def encode_string_for_sql(self, string: str) -> str:
        """This escapes values that contain newlines correctly."""
        return string.encode("unicode_escape").decode("utf-8")

    def get_max_table_name_length(self) -> int:
        return 63

    def get_max_sql_statement_length(self) -> int:
        # What is the maximum query length of common analytical databases?
        # ChatGPT said:
        # Here are the maximum query lengths for some common analytical databases:
        # PostgreSQL: 1 GB
        # MySQL: 1 MB (configurable via max_allowed_packet)
        # SQL Server: 65,536 bytes (approximately 65 KB)
        # Oracle: 64 KB (depends on SQL string encoding)
        # Snowflake: 1 MB
        # BigQuery: No documented limit on query size, but practical limits on complexity and performance.
        return 63 * 1024 * 1024

    def get_preferred_number_of_rows_for_insert(self) -> int:
        # 10000 is the default number of rows for insert in a single SQL statement that is sent to the data source.
        # Please overwrite this for each data source as needed.
        # Currently, we set this value relateively low so the memory consumption of the Python library is not too high.
        return 10000

    def is_quoted(self, identifier: str) -> bool:
        return identifier.startswith(self.DEFAULT_QUOTE_CHAR) and identifier.endswith(self.DEFAULT_QUOTE_CHAR)

    def default_numeric_precision(self) -> Optional[int]:
        return None

    def default_numeric_scale(self) -> Optional[int]:
        return None

    def get_sql_data_type_class(self) -> type:
        return SqlDataType

    def supports_case_sensitive_column_names(self) -> bool:
        return True

    def apply_sampling(
        self,
        sql: str,
        sampler_limit: Number,
        sampler_type: SamplerType,
    ) -> str:
        """Bound `sql` to a sample of the rows.

        A dialect that cannot express a sample as a TABLESAMPLE clause, but can another way,
        overrides this entirely — soda-mysql wraps each source in a row-limited derived table.
        One that cannot sample at all runs unsampled, with a warning from apply_sampling_to_sql.
        """
        return apply_sampling_to_sql(
            sql=sql,
            sampler_limit=sampler_limit,
            sampler_type=sampler_type,
            read_dialect=self.SQLGLOT_DIALECT,
            write_dialect=self.SQLGLOT_DIALECT,
        )

    ########################################################
    # Metadata columns query
    ########################################################

    def build_columns_metadata_from_clause(self, table_namespace: DataSourceNamespace) -> FROM:
        """
        Builds the FROM clause for querying column metadata.
        Purpose of this method is to allow specific data source to override.
        """
        return FROM(self.table_columns()).IN(self.information_schema_namespace_elements(table_namespace))

    def _build_columns_metadata_select_columns(self) -> list:
        return [
            self.column_column_name(),
            self.column_data_type(),
            *(
                [self.column_data_type_max_length()]
                if self.supports_data_type_character_maximum_length() and self.column_data_type_max_length()
                else []
            ),
            *(
                [self.column_data_type_numeric_precision()]
                if self.supports_data_type_numeric_precision() and self.column_data_type_numeric_precision()
                else []
            ),
            *(
                [self.column_data_type_numeric_scale()]
                if self.supports_data_type_numeric_scale() and self.column_data_type_numeric_scale()
                else []
            ),
            *(
                [self.column_data_type_datetime_precision()]
                if self.supports_data_type_datetime_precision() and self.column_data_type_datetime_precision()
                else []
            ),
        ]

    def build_columns_metadata_query_str(self, table_namespace: DataSourceNamespace, table_name: str) -> str:
        """
        Builds the full SQL query to query table names from the data source metadata.
        """

        database_name: str | None = table_namespace.get_database_for_metadata_query()
        schema_name: str = table_namespace.get_schema_for_metadata_query()

        return self.build_select_sql(
            [
                SELECT(self._build_columns_metadata_select_columns()),
                self.build_columns_metadata_from_clause(table_namespace),
                WHERE(
                    AND(
                        [
                            *(
                                [EQ(self.column_table_catalog(), LITERAL(self.metadata_casify(database_name)))]
                                if database_name
                                else []
                            ),
                            EQ(self.column_table_schema(), LITERAL(self.metadata_casify(schema_name))),
                            EQ(self.column_table_name(), LITERAL(self.metadata_casify(table_name))),
                        ]
                    )
                ),
                ORDER_BY_ASC(ORDINAL_POSITION()),
            ]
        )

    def build_all_columns_metadata_query_str(
        self, table_namespace: DataSourceNamespace, table_names: list[str] | None = None
    ) -> str:
        """
        Builds a SQL query to fetch column metadata for tables in a schema.
        Same as build_columns_metadata_query_str but without filtering on a single table_name,
        and with table_name included in the SELECT columns.
        When table_names is provided, adds an IN filter to only return columns for those tables.
        """

        database_name: str | None = table_namespace.get_database_for_metadata_query()
        schema_name: str = table_namespace.get_schema_for_metadata_query()

        where_conditions = [
            *([EQ(self.column_table_catalog(), LITERAL(self.metadata_casify(database_name)))] if database_name else []),
            EQ(self.column_table_schema(), LITERAL(self.metadata_casify(schema_name))),
        ]
        if table_names is not None and len(table_names) > 0:  # Table names must be provided to use the IN clause
            where_conditions.append(
                IN(
                    self.column_table_name(),
                    [LITERAL(self.metadata_casify(name)) for name in table_names],
                )
            )

        return self.build_select_sql(
            [
                SELECT([self.column_table_name()] + self._build_columns_metadata_select_columns()),
                self.build_columns_metadata_from_clause(table_namespace),
                WHERE(AND(where_conditions)),
                ORDER_BY_ASC(ORDINAL_POSITION()),
            ]
        )

    def build_schemas_metadata_from_clause(self, table_namespace: Optional[DataSourceNamespace] = None) -> FROM:
        """
        FROM clause for the schemas metadata query. Defaults to information_schema.schemata.

        Override in dialects whose schema listing must not come from information_schema.
        (e.g. Redshift, where information_schema.schemata is visibility-scoped to the schema
        OWNER and therefore misses schemas the current user only has USAGE/CREATE on.)
        """
        information_schema_namespace_elements = self.information_schema_namespace_elements(table_namespace)
        return FROM(self.table_schemata()).IN(information_schema_namespace_elements)

    def build_schemas_metadata_query_str(
        self, table_namespace: Optional[DataSourceNamespace] = None, filter_on_schema_name: Optional[str] = None
    ) -> str:
        """
        Builds the full SQL query to query schema names from the data source metadata.
        Optionally filters by database/catalog if provided in table_namespace.

        If the filter_on_schema_name is provided, it will only return the schema name that matches the filter. This is useful to check if a schema exists.
        """
        database_name: str | None = table_namespace.get_database_for_metadata_query() if table_namespace else None

        select_elements = [
            SELECT([self.column_schema_name()]),
            self.build_schemas_metadata_from_clause(table_namespace),
        ]

        and_elements = [
            EQ(self.column_schemata_catalog_name(), LITERAL(self.metadata_casify(database_name))),
        ]

        if filter_on_schema_name:
            and_elements.append(EQ(self.column_schema_name(), LITERAL(self.metadata_casify(filter_on_schema_name))))

        if database_name:
            select_elements.append(WHERE(AND(and_elements)))

        return self.build_select_sql(select_elements)

    def extract_column_index(self, column_name: str, columns: list[Tuple[Any, ...]]) -> int:
        column_names = [c[0] for c in columns]
        return column_names.index(column_name)

    def extract_data_type_name(self, row: Tuple[Any, ...], columns: list[Tuple[Any, ...]]) -> str:
        return row[1]

    def extract_source_data_type(self, row: Tuple[Any, ...], columns: list[Tuple[Any, ...]]) -> str:
        return row[1]

    def extract_character_maximum_length(self, row: Tuple[Any, ...], columns: list[Tuple[Any, ...]]) -> Optional[int]:
        """Extract character maximum length from column metadata.  Typically this is just the value of a specific column."""
        data_type_name: str = self.extract_data_type_name(row, columns)
        if not self.data_type_has_parameter_character_maximum_length(data_type_name):
            return None
        if self.supports_data_type_character_maximum_length() and self.column_data_type_max_length():
            col_index = self.extract_column_index(self.column_data_type_max_length(), columns)
            return row[col_index]
        return None

    def extract_numeric_precision(self, row: Tuple[Any, ...], columns: list[Tuple[Any, ...]]) -> Optional[int]:
        """Extract numeric precision from column metadata.  Typically this is just the value of a specific column."""
        data_type_name: str = self.extract_data_type_name(row, columns)
        if not self.data_type_has_parameter_numeric_precision(data_type_name):
            return None

        if self.supports_data_type_numeric_precision() and self.column_data_type_numeric_precision():
            col_index = self.extract_column_index(self.column_data_type_numeric_precision(), columns)
            return row[col_index]
        return None

    def extract_numeric_scale(self, row: Tuple[Any, ...], columns: list[Tuple[Any, ...]]) -> Optional[int]:
        """Extract numeric scale from column metadata.  Typically this is just the value of a specific column."""
        data_type_name: str = self.extract_data_type_name(row, columns)
        if not self.data_type_has_parameter_numeric_scale(data_type_name):
            return None

        if self.supports_data_type_numeric_scale() and self.column_data_type_numeric_scale():
            col_index = self.extract_column_index(self.column_data_type_numeric_scale(), columns)
            return row[col_index]
        return None

    def extract_datetime_precision(self, row: Tuple[Any, ...], columns: list[Tuple[Any, ...]]) -> Optional[int]:
        """Extract datetime precision from column metadata.  Typically this is just the value of a specific column."""
        data_type_name: str = self.extract_data_type_name(row, columns)
        if not self.data_type_has_parameter_datetime_precision(data_type_name):
            return None

        if self.supports_data_type_datetime_precision() and self.column_data_type_datetime_precision():
            col_index = self.extract_column_index(self.column_data_type_datetime_precision(), columns)
            return row[col_index]
        return None

    def normalize_column_metadata(self, column_metadata: ColumnMetadata, row: tuple, columns: tuple[tuple]) -> None:
        """Apply data-source-specific normalization before the native type is mapped to a Soda type."""

    def build_column_metadatas_from_query_result(self, query_result: QueryResult) -> list[ColumnMetadata]:
        column_metadatas: list[ColumnMetadata] = []
        soda_data_type_by_name = self.get_soda_data_type_name_by_data_source_data_type_names()
        for row in query_result.rows:
            column_name: str = row[0]
            data_type_name: str = self.format_metadata_data_type(self.extract_data_type_name(row, query_result.columns))
            character_maximum_length: Optional[int] = self.extract_character_maximum_length(row, query_result.columns)
            numeric_precision: Optional[int] = self.extract_numeric_precision(row, query_result.columns)
            numeric_scale: Optional[int] = self.extract_numeric_scale(row, query_result.columns)
            datetime_precision: Optional[int] = self.extract_datetime_precision(row, query_result.columns)

            column_metadata = ColumnMetadata(
                column_name=column_name,
                sql_data_type=self.get_sql_data_type_class()(
                    name=data_type_name,
                    character_maximum_length=character_maximum_length,
                    numeric_precision=numeric_precision,
                    numeric_scale=numeric_scale,
                    datetime_precision=datetime_precision,
                ),
                source_data_type=self.extract_source_data_type(row, query_result.columns),
            )
            self.normalize_column_metadata(column_metadata, row, query_result.columns)
            column_metadata.soda_data_type = soda_data_type_by_name.get(column_metadata.sql_data_type.name)
            column_metadatas.append(column_metadata)
        return column_metadatas

    def get_column_name(self, column: Any) -> str:
        """Extract the column name from an element in cursor.description"""
        if type(column) == tuple:
            return column[0]
        try:
            return column.name
        except:
            raise NotImplementedError(f"Unknown column type: {type(column)}")

    def get_column_index(self, column_name: str, columns: list[Any]) -> int:
        """Extract the column index from an element in cursor.description"""
        col_names = [self.get_column_name(c) for c in columns]
        return col_names.index(column_name)

    def convert_str_to_datetime(self, datetime_str: str) -> datetime:
        return convert_str_to_datetime(datetime_str)

    def convert_datetime_to_str(self, datetime: datetime) -> str:
        return convert_datetime_to_str(datetime)

    def supports_views(self) -> bool:
        """Default True. Override to False for data sources that don't support views (e.g. Dremio).
        Even when True, DataSourceImpl.try_create_view() will catch runtime failures and cache the result."""
        return True

    def supports_materialized_views(self) -> bool:
        """Default False — new data sources must explicitly opt in (e.g. Postgres, Redshift, Trino).
        Even when True, DataSourceImpl.try_create_materialized_view() will catch runtime failures and cache the result.
        """
        return False
