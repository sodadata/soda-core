"""
Tests for AggregateCheckYaml parsing.

Focuses on the unique field:
- function: required aggregation function name
- Extends MissingAncValidityCheckYaml (inherits metric, unit, threshold)
- Dataset-level only

Common fields (name, filter, threshold, metric, attributes) are tested in test_common_check_yaml_features.py.
"""

import pytest
from helpers.yaml_parsing_helpers import parse_check_from_contract, parse_contract
from soda_core.common.logs import Logs


class TestAggregateCheckYamlParsing:
    def test_aggregate_parses_function(self):
        """Aggregate check parses its unique field: function."""
        yaml_str = """
            dataset: schema/table
            columns: []
            checks:
              - aggregate:
                  function: AVG
        """
        check = parse_check_from_contract(yaml_str)
        assert check.type_name == "aggregate"
        assert check.function == "AVG"
        assert check.name is None
        assert check.filter is None
        assert check.threshold is None


@pytest.mark.parametrize(
    "check_yaml",
    [
        """
          - aggregate:
              function: sum
              threshold: {metric: percent, must_be_less_than: 5}
        """,
        """
          - freshness:
              column: updated_at
              threshold: {metric: percent, unit: day, must_be_less_than: 1}
        """,
        """
          - metric:
              expression: "COUNT(*)"
              threshold: {metric: percent, must_be_less_than: 5}
        """,
    ],
)
def test_threshold_metric_percent_not_allowed_on_value_checks(check_yaml):
    logs = Logs()
    try:
        indented_check = "\n".join("  " + line for line in check_yaml.strip().splitlines())
        parse_contract(f"dataset: schema/table\ncolumns: []\nchecks:\n{indented_check}\n")
        assert logs.has_errors
        assert "'metric' not allowed" in logs.get_errors_str()
    finally:
        logs.close()
