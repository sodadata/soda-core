import logging
from typing import Optional

import pytest
from helpers.test_functions import dedent_and_strip
from helpers.yaml_parsing_helpers import parse_contract
from soda_core.common.yaml import ContractYamlSource, YamlObject
from soda_core.contracts.impl.contract_verification_impl import ThresholdImpl
from soda_core.contracts.impl.contract_yaml import ThresholdYaml


@pytest.mark.parametrize("threshold_level", [None, "fail", "warn"])
def test_threshold_must_be(threshold_level):
    threshold_level_yaml = ""
    if threshold_level:
        threshold_level_yaml = f"level: {threshold_level}"

    threshold: ThresholdImpl = parse_threshold(
        f"""
        must_be: 0
        {threshold_level_yaml}
    """
    )

    assert threshold.get_assertion_summary("m") == "m = 0"
    assert not threshold.passes(-1)
    assert threshold.passes(0)
    assert not threshold.passes(1)

    assert_threshold_level(threshold_level, threshold)


def test_threshold_must_not_be():
    threshold: ThresholdImpl = parse_threshold(
        """
        must_not_be: 0
    """
    )

    assert threshold.get_assertion_summary("m") == "m != 0"
    assert threshold.passes(-1)
    assert not threshold.passes(0)
    assert threshold.passes(1)


def test_threshold_greater_than():
    threshold: ThresholdImpl = parse_threshold(
        """
        must_be_greater_than: 0
    """
    )

    assert threshold.get_assertion_summary("m") == "0 < m"
    assert not threshold.passes(-1)
    assert not threshold.passes(0)
    assert threshold.passes(1)


def test_threshold_greater_than_or_equal():
    threshold: ThresholdImpl = parse_threshold(
        """
        must_be_greater_than_or_equal: 0
    """
    )

    assert threshold.get_assertion_summary("m") == "0 <= m"
    assert not threshold.passes(-1)
    assert threshold.passes(0)
    assert threshold.passes(1)


def test_threshold_less_than():
    threshold: ThresholdImpl = parse_threshold(
        """
        must_be_less_than: 0
    """
    )

    assert threshold.get_assertion_summary("m") == "m < 0"
    assert threshold.passes(-1)
    assert not threshold.passes(0)
    assert not threshold.passes(1)


def test_threshold_less_than_or_equal():
    threshold: ThresholdImpl = parse_threshold(
        """
        must_be_less_than_or_equal: 0
    """
    )

    assert threshold.get_assertion_summary("m") == "m <= 0"
    assert threshold.passes(-1)
    assert threshold.passes(0)
    assert not threshold.passes(1)


def test_threshold_between():
    threshold: ThresholdImpl = parse_threshold(
        """
        must_be_between:
          greater_than_or_equal: 0
          less_than_or_equal: 1
    """
    )

    assert threshold.get_assertion_summary("m") == "0 <= m <= 1"
    assert not threshold.passes(-1)
    assert threshold.passes(0)
    assert threshold.passes(1)
    assert not threshold.passes(2)


def test_threshold_custom_inner():
    threshold: ThresholdImpl = parse_threshold(
        """
        must_be_between:
            greater_than: 0
            less_than_or_equal: 2
    """
    )

    assert threshold.get_assertion_summary("m") == "0 < m <= 2"
    assert not threshold.passes(-1)
    assert not threshold.passes(0)
    assert threshold.passes(1)
    assert threshold.passes(2)
    assert not threshold.passes(3)


def test_threshold_not_between():
    threshold: ThresholdImpl = parse_threshold(
        """
        must_be_not_between:
          greater_than_or_equal: 2
          less_than_or_equal: 0
    """
    )

    assert threshold.get_assertion_summary("m") == "m <= 0 or 2 <= m"
    assert threshold.passes(-1)
    assert threshold.passes(0)
    assert not threshold.passes(1)
    assert threshold.passes(2)
    assert threshold.passes(3)


def test_threshold_custom_outer():
    threshold: ThresholdImpl = parse_threshold(
        """
        must_be_not_between:
            less_than_or_equal: 0
            greater_than: 2
    """
    )

    assert threshold.get_assertion_summary("m") == "m <= 0 or 2 < m"
    assert threshold.passes(-1)
    assert threshold.passes(0)
    assert not threshold.passes(1)
    assert not threshold.passes(2)
    assert threshold.passes(3)


@pytest.mark.parametrize(
    "threshold_yaml_str",
    [
        "must_not_be: .nan",
        "must_be_less_than: .inf",
        "must_be_less_than: 1e999",
        "must_be_greater_than: -.inf",
        "must_be_greater_than_or_equal: .nan",
        "must_be_less_than_or_equal: .inf",
        "must_be: true",
        "must_be: false",
        "must_be_between: {greater_than: .nan, less_than: 5}",
        "must_be_between: {greater_than: 0, less_than: .inf}",
        "must_be_not_between: {greater_than: true, less_than: 5}",
    ],
)
def test_threshold_non_finite_and_bool_values_are_rejected(threshold_yaml_str, caplog):
    with caplog.at_level(logging.ERROR):
        threshold_yaml = parse_threshold_yaml(threshold_yaml_str)
        threshold = ThresholdImpl.create(threshold_yaml=threshold_yaml)

    assert "must be a finite number" in caplog.text
    assert threshold is None


def test_threshold_invalid_value_falls_back_to_default_with_error(caplog):
    default_threshold = parse_threshold("must_be: 0")

    with caplog.at_level(logging.ERROR):
        threshold_yaml = parse_threshold_yaml("must_be_less_than: .inf")
        threshold = ThresholdImpl.create(threshold_yaml=threshold_yaml, default_threshold=default_threshold)

    # The default is built, but the parse error is what stops this from
    # silently verifying green: error logs flip the contract to ERROR.
    assert "must be a finite number" in caplog.text
    assert threshold is default_threshold


def test_threshold_invalid_additional_value_is_rejected_with_error(caplog):
    with caplog.at_level(logging.ERROR):
        threshold_yaml = parse_threshold_yaml(
            """
            must_be_less_than: 1
            additional:
              must_be_less_than: .nan
              level: warn
            """
        )

    assert "must be a finite number" in caplog.text
    assert threshold_yaml.must_be_less_than == 1
    assert threshold_yaml.additional.must_be_less_than is None


def test_threshold_huge_int_is_accepted(caplog):
    huge = "1" + "0" * 400
    with caplog.at_level(logging.ERROR):
        threshold = parse_threshold(f"must_be_less_than: {huge}")

    assert "must be a finite number" not in caplog.text
    assert threshold.passes(10**9)


@pytest.mark.parametrize("variable_value", [float("nan"), float("inf"), True, complex(float("nan"), 0), complex(1, 0)])
def test_threshold_non_finite_variable_value_is_rejected(variable_value, caplog):
    contract_yaml = """
    variables:
      bound:
        default: 5
    dataset: my_data_source/my_dataset
    columns: []
    checks:
      - row_count:
          threshold:
            must_not_be: ${var.bound}
    """
    with caplog.at_level(logging.ERROR):
        contract = parse_contract(contract_yaml, variables={"bound": variable_value})

    assert "must be a finite number" in caplog.text
    assert contract.checks[0].threshold.must_not_be is None


def test_threshold_one_invalid_of_two_comparisons_errors(caplog):
    with caplog.at_level(logging.ERROR):
        threshold_yaml = parse_threshold_yaml(
            """
            must_be_greater_than: 0
            must_be_less_than: .inf
            """
        )
        threshold = ThresholdImpl.create(threshold_yaml=threshold_yaml)

    # A threshold is built from the surviving comparison; the parse error
    # is what flips the contract to ERROR instead of silently passing.
    assert "must be a finite number" in caplog.text
    assert threshold is not None
    assert threshold.must_be_greater_than == 0


def parse_threshold_yaml(threshold_yaml_str: str) -> ThresholdYaml:
    yaml_source = ContractYamlSource.from_str(dedent_and_strip(threshold_yaml_str))
    return ThresholdYaml(threshold_yaml_object=yaml_source.parse())


def parse_threshold(threshold_yaml: str) -> ThresholdImpl:
    dedented_threshold_yaml: str = dedent_and_strip(threshold_yaml)
    yaml_source = ContractYamlSource.from_str(dedented_threshold_yaml)
    yaml_object: YamlObject = yaml_source.parse()
    threshold_yaml: ThresholdYaml = ThresholdYaml(
        threshold_yaml_object=yaml_object,
    )
    return ThresholdImpl.create(threshold_yaml=threshold_yaml)


def assert_threshold_level(expected_level: Optional[str], actual_threshold: ThresholdImpl):
    if expected_level is None:
        assert actual_threshold.level.value == "fail"
    else:
        assert actual_threshold.level.value == expected_level
