from __future__ import annotations

from numbers import Number

import sqlglot
from soda_core.common.logging_constants import soda_logger
from soda_core.common.sql_ast import SamplerType
from sqlglot import exp

logger = soda_logger


def build_sample_clause(sampler_limit: Number, sampler_type: SamplerType) -> exp.TableSample:
    if sampler_limit <= 0:
        raise ValueError("sampler_limit must be positive")

    size = exp.Literal.number(sampler_limit)
    sample = exp.TableSample()

    if sampler_type == SamplerType.ABSOLUTE_LIMIT:
        sample.set("size", size)
    else:
        raise ValueError(f"Unsupported sample type: {sampler_type}")

    return sample


def attach_sample_to_relation(rel: exp.Expression, sampler_limit: Number, sampler_type: SamplerType) -> None:
    """
    Attach a TableSample clause to a relation (Table or Subquery),
    unless it already has one.
    """
    if rel is None:
        return

    if rel.args.get("sample"):
        return

    if isinstance(rel, (exp.Table, exp.Subquery)):
        rel.set("sample", build_sample_clause(sampler_limit, sampler_type))


def _normalized_name(identifier: exp.Identifier, dialect: sqlglot.Dialect) -> str:
    # The dialect decides case folding, including quoted versus unquoted
    # forms of the same name, so WITH cte AS (...) FROM "cte" still matches
    # on Postgres and WITH `Cte` AS (...) FROM cte matches on BigQuery.
    return dialect.normalize_identifier(identifier.copy()).name


def _is_cte_reference(table: exp.Table, cte_names: frozenset[str], dialect: sqlglot.Dialect) -> bool:
    # A CTE reference is always unqualified: myschema.orders is a real table
    # even when a CTE called orders exists. The table name decides, not the
    # alias, so FROM cte c and JOIN cte are references too.
    if not cte_names or table.args.get("db") or table.args.get("catalog"):
        return False
    if not isinstance(table.this, exp.Identifier):
        return False
    return _normalized_name(table.this, dialect) in cte_names


def _defined_cte_names(with_: exp.With, dialect: sqlglot.Dialect) -> list[str | None]:
    names = []
    for cte in with_.expressions:
        alias = cte.args.get("alias")
        names.append(
            _normalized_name(alias.this, dialect) if alias and isinstance(alias.this, exp.Identifier) else None
        )
    return names


def _cte_body_scope(
    cte_names: frozenset[str],
    defined: set[str],
    names: list[str | None],
    name: str | None,
    recursive: bool,
    implicit_recursive: bool,
) -> frozenset[str]:
    body_names = cte_names | defined
    if recursive:
        body_names = body_names | {n for n in names if n}
    elif implicit_recursive and name:
        body_names = body_names | {name}
    return frozenset(body_names)


def _push_cte_bodies(
    stack: list[tuple[exp.Expression, frozenset[str]]],
    with_: exp.With,
    names: list[str | None],
    cte_names: frozenset[str],
    implicit_recursive: bool,
) -> set[str]:
    defined: set[str] = set()
    recursive = bool(with_.args.get("recursive"))
    for cte, name in zip(with_.expressions, names):
        scope = _cte_body_scope(cte_names, defined, names, name, recursive, implicit_recursive)
        stack.append((cte.this, scope))
        if name:
            defined.add(name)
    return defined


def _push_non_with_children(
    stack: list[tuple[exp.Expression, frozenset[str]]],
    node: exp.Expression,
    cte_names: frozenset[str],
) -> None:
    for key, child in node.args.items():
        if key not in ("with_", "with"):
            _push_children(stack, child, cte_names)


def _handle_with(
    stack: list[tuple[exp.Expression, frozenset[str]]],
    node: exp.Expression,
    cte_names: frozenset[str],
    dialect: sqlglot.Dialect,
    implicit_recursive: bool,
) -> bool:
    with_ = node.args.get("with_") or node.args.get("with")
    if not isinstance(with_, exp.With):
        return False
    names = _defined_cte_names(with_, dialect)
    defined = _push_cte_bodies(stack, with_, names, cte_names, implicit_recursive)
    _push_non_with_children(stack, node, frozenset(cte_names | defined))
    return True


def _attach_table_source(
    node: exp.Expression,
    cte_names: frozenset[str],
    dialect: sqlglot.Dialect,
    sampler_limit: Number,
    sampler_type: SamplerType,
) -> None:
    if not isinstance(node, (exp.From, exp.Join)):
        return
    target = node.this
    if isinstance(target, exp.Table) and not _is_cte_reference(target, cte_names, dialect):
        attach_sample_to_relation(target, sampler_limit, sampler_type)


def _attach_samples(
    tree: exp.Expression,
    dialect: sqlglot.Dialect,
    implicit_recursive: bool,
    sampler_limit: Number,
    sampler_type: SamplerType,
) -> None:
    """Sample every FROM/JOIN table source in tree, skipping CTE references.

    Each stack entry carries the CTE names in scope at that node. A WITH
    clause extends the scope for its main query and for later CTE bodies;
    a CTE's own name is only in scope inside its body when the WITH is
    RECURSIVE, so WITH orders AS (SELECT * FROM orders) samples the inner
    real table. T-SQL has no RECURSIVE keyword and Snowflake makes it
    optional, so on those dialects every WITH is treated as recursive.
    Subqueries inherit the scope, and a CTE defined inside a subquery does not leak out of it. Subquery sources are not sampled
    themselves, as their inner tables are reached by this same walk. The
    walk uses an explicit stack: long UNION or OR chains nest deeply
    enough to overflow recursion.
    """
    stack: list[tuple[exp.Expression, frozenset[str]]] = [(tree, frozenset())]
    while stack:
        node, cte_names = stack.pop()
        if _handle_with(stack, node, cte_names, dialect, implicit_recursive):
            continue
        _attach_table_source(node, cte_names, dialect, sampler_limit, sampler_type)
        for child in node.args.values():
            _push_children(stack, child, cte_names)


def _push_children(
    stack: list[tuple[exp.Expression, frozenset[str]]],
    child: object,
    cte_names: frozenset[str],
) -> None:
    if isinstance(child, exp.Expression):
        stack.append((child, cte_names))
    elif isinstance(child, list):
        for item in child:
            if isinstance(item, exp.Expression):
                stack.append((item, cte_names))


def apply_sampling_to_sql(
    sql: str,
    sampler_limit: Number,
    sampler_type: SamplerType,
    read_dialect: str | None = None,
    write_dialect: str | None = None,
) -> str:
    """
    Add TABLESAMPLE / SAMPLE to every table-like source in all FROM and JOIN clauses,
    including inside CTEs and subqueries.

    Exact rendering is dialect-specific.
    """
    tree = sqlglot.parse_one(sql, read=read_dialect) if read_dialect else sqlglot.parse_one(sql)

    # Rendered before anything is attached, so the comparison at the end is against this dialect's
    # own formatting of the same tree rather than against the caller's input string.
    unsampled_sql: str = tree.sql(dialect=write_dialect, pretty=True) if write_dialect else tree.sql(pretty=True)

    dialect = (
        sqlglot.Dialect.get_or_raise(read_dialect or write_dialect)
        if (read_dialect or write_dialect)
        else sqlglot.Dialect()
    )
    _attach_samples(
        tree,
        dialect,
        (read_dialect or write_dialect or "").lower() in ("tsql", "fabric", "snowflake"),
        sampler_limit,
        sampler_type,
    )

    sampled_sql: str = tree.sql(dialect=write_dialect, pretty=True) if write_dialect else tree.sql(pretty=True)

    # A dialect with no TABLESAMPLE is not an error to sqlglot: the clause sits in the tree and the
    # generator drops it, so the statement comes back semantically unchanged and the caller believes
    # it sampled. Comparing against the unsampled render of the SAME tree is what detects that —
    # comparing against the input string would not, because the generator reformats regardless.
    #
    # Not gated on SqlDialect.supports_sampler: that flag does not mean what its name suggests.
    # postgres, duckdb, bigquery, sqlserver and trino all render a working TABLESAMPLE while
    # returning False from it, so refusing on the flag would disable sampling that works today.
    if sampled_sql == unsampled_sql:
        logger.warning(
            f"Sampling was requested ({sampler_type.name}, limit {sampler_limit}) but dialect "
            f"'{write_dialect or read_dialect}' renders no sample clause, so the query runs over "
            f"the full dataset. Results will not be sampled."
        )
    return sampled_sql
