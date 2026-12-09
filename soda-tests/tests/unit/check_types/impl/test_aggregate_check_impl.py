"""
Unit tests for aggregate check implementations — unique logic only.

The aggregate metric must exclude both missing and invalid values from the
aggregated column: a value that is missing (e.g. a -1 sentinel) or invalid
(e.g. above valid_max) must not contribute to avg/sum/min/max. Generic
threshold pass/fail/warn/NOT_EVALUATED patterns are covered in
test_threshold_checks.py.
"""

from types import SimpleNamespace

import pytest
from helpers.impl_test_helpers import build_contract_impl
from soda_core.common.sql_dialect import SqlDialect
from soda_core.contracts.impl.check_types.aggregate_check import AggregateCheckImpl


def _aggregate_sql(column_config: str) -> str:
    contract_yaml = f"""
    dataset: my_data_source/my_dataset
    columns:
      - name: age
        data_type: integer
{column_config}
        checks:
          - aggregate:
              function: avg
              threshold:
                must_be: 5
    """
    contract_impl = build_contract_impl(contract_yaml)
    check = contract_impl.all_check_impls[0]
    assert isinstance(check, AggregateCheckImpl)
    metric = check.aggregate_metric
    # build_contract_impl runs without a data source; sql_expression only
    # needs the dialect to render the aggregate function.
    metric.data_source_impl = SimpleNamespace(sql_dialect=SqlDialect())
    return SqlDialect().build_expression_sql(metric.sql_expression())


@pytest.mark.parametrize(
    "column_config, expected_sql",
    [
        (
            "        missing_values: [-1]",
            'AVG(CASE WHEN NOT(("age" IS NULL OR "age" IN (-1))) THEN "age" END)',
        ),
        (
            "        valid_max: 100",
            'AVG(CASE WHEN NOT(("age" IS NULL OR "age" > 100)) THEN "age" END)',
        ),
        (
            "        missing_values: [-1]\n        valid_max: 100",
            'AVG(CASE WHEN NOT((("age" IS NULL OR "age" IN (-1)) OR "age" > 100)) THEN "age" END)',
        ),
    ],
)
def test_aggregate_excludes_missing_and_invalid_values(column_config, expected_sql):
    """Missing and invalid values are both excluded, independently: the
    CASE WHEN condition must be NOT(missing OR invalid), not
    NOT(missing AND invalid) — the latter only excludes values that are
    missing and invalid at the same time, so a -1 sentinel and a value
    above valid_max would both leak into the aggregate."""
    assert _aggregate_sql(column_config) == expected_sql
