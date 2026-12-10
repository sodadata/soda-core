"""
Tests for InvalidCheckYaml parsing.

Focuses on unique fields:
- invalid_values, invalid_format (regex + name)
- valid_values, valid_format (regex + name)
- valid_min, valid_max
- valid_reference_data (dataset + column)
- Extends MissingAncValidityCheckYaml (inherits metric, unit, threshold)
- Column-level only

Common fields (name, filter, threshold, metric, attributes) are tested in test_common_check_yaml_features.py.
"""


from helpers.yaml_parsing_helpers import parse_column_check


class TestInvalidCheckYamlParsing:
    def test_invalid_parses_values_formats_and_ranges(self):
        """Invalid check parses all value, format, and range fields together."""
        yaml_str = """
            dataset: schema/table
            columns:
              - name: my_column
                checks:
                  - invalid:
                      invalid_values: ["bad", "wrong"]
                      invalid_format:
                        regex: "^[Xx][Xx]{2}$"
                        name: "invalid_pattern"
                      valid_values: ["yes", "no"]
                      valid_format:
                        regex: "^[0-9]{3}-[0-9]{4}$"
                        name: "phone_format"
                      valid_min: 0
                      valid_max: 100
        """
        check = parse_column_check(yaml_str)
        assert check.type_name == "invalid"
        assert check.invalid_values == ["bad", "wrong"]
        assert check.invalid_format.regex == "^[Xx][Xx]{2}$"
        assert check.invalid_format.name == "invalid_pattern"
        assert check.valid_values == ["yes", "no"]
        assert check.valid_format.regex == "^[0-9]{3}-[0-9]{4}$"
        assert check.valid_format.name == "phone_format"
        assert check.valid_min == 0
        assert check.valid_max == 100
        assert check.name is None
        assert check.filter is None
        assert check.threshold is None

    def test_invalid_parses_valid_reference_data(self):
        """Invalid check parses valid_reference_data with dataset and column."""
        yaml_str = """
            dataset: schema/table
            columns:
              - name: my_column
                checks:
                  - invalid:
                      valid_reference_data:
                        dataset: schema/ref_table
                        column: "ref_column"
        """
        check = parse_column_check(yaml_str)
        assert check.valid_reference_data is not None
        assert check.valid_reference_data.dataset == "schema/ref_table"
        assert check.valid_reference_data.column == "ref_column"


class TestValidLengthYamlParsing:
    """valid_length / valid_min_length / valid_max_length are lengths: they
    must end up as non-negative ints, because is_invalid_expr only emits a
    LENGTH clause for int values. A YAML float such as 5.0 used to be stored
    as-is and then silently dropped from the generated SQL, so the check
    passed every row without any error."""

    @staticmethod
    def _yaml(key: str, value: str) -> str:
        return f"""
            dataset: schema/table
            columns:
              - name: my_column
                checks:
                  - invalid:
                      {key}: {value}
        """

    def test_integral_float_length_is_coerced_to_int(self):
        check = parse_column_check(self._yaml("valid_length", "5.0"))
        assert check.valid_length == 5
        assert isinstance(check.valid_length, int)

    def test_integral_float_min_max_length_are_coerced_to_int(self):
        yaml_str = """
            dataset: schema/table
            columns:
              - name: my_column
                checks:
                  - invalid:
                      valid_min_length: 2.0
                      valid_max_length: 8.0
        """
        check = parse_column_check(yaml_str)
        assert check.valid_min_length == 2
        assert isinstance(check.valid_min_length, int)
        assert check.valid_max_length == 8
        assert isinstance(check.valid_max_length, int)

    def test_fractional_length_is_an_error(self, caplog):
        with caplog.at_level("ERROR"):
            check = parse_column_check(self._yaml("valid_length", "2.5"))
        assert check.valid_length is None
        assert "'valid_length' must be a non-negative integer" in caplog.text

    def test_negative_length_is_an_error(self, caplog):
        with caplog.at_level("ERROR"):
            check = parse_column_check(self._yaml("valid_max_length", "-1"))
        assert check.valid_max_length is None
        assert "'valid_max_length' must be a non-negative integer" in caplog.text

    def test_boolean_length_is_an_error(self, caplog):
        with caplog.at_level("ERROR"):
            check = parse_column_check(self._yaml("valid_length", "true"))
        assert check.valid_length is None
        assert "'valid_length' must be a non-negative integer" in caplog.text
