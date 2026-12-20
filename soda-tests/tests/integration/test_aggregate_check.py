import pytest
from helpers.data_source_test_helper import DataSourceTestHelper
from helpers.mock_soda_cloud import MockResponse
from helpers.test_functions import get_diagnostic_value
from helpers.test_table import TestTableSpecification
from soda_core.contracts.contract_verification import CheckOutcome, CheckResult, ContractVerificationResult

test_table_specification = (
    TestTableSpecification.builder()
    .table_purpose("aggregate")
    .column_varchar("country", 3)
    .column_integer("age")
    .column_integer("age_wm")
    .column_integer("age_wi")
    .rows(
        rows=[
            ("USA", 5, 0, 0),
            ("BE", None, 5, 999),
            ("BE", 0, -1, 10),
            ("BE", None, 10, 5),
            ("BE", 10, None, None),
        ]
    )
    .build()
)


def test_aggregate_function_avg(data_source_test_helper: DataSourceTestHelper):
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    data_source_test_helper.enable_soda_cloud_mock(
        [
            MockResponse(status_code=200, json_object={"fileId": "a81bc81b-dead-4e5d-abff-90865d1e13b1"}),
        ]
    )

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_pass(
        test_table=test_table,
        contract_yaml_str=f"""
            columns:
              - name: age
                checks:
                  - aggregate:
                      function: avg
                      threshold:
                        must_be: 5
        """,
    )
    check_result: CheckResult = contract_verification_result.check_results[0]
    assert get_diagnostic_value(check_result, "avg") == 5

    soda_core_insert_scan_results_command = data_source_test_helper.soda_cloud.requests[1].json
    check_json: dict = soda_core_insert_scan_results_command["checks"][0]
    assert check_json["diagnostics"]["v4"] == {"type": "aggregate", "datasetRowsTested": 5, "checkRowsTested": 5}


def test_aggregate_function_min_length(data_source_test_helper: DataSourceTestHelper):
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    data_source_test_helper.enable_soda_cloud_mock(
        [
            MockResponse(status_code=200, json_object={"fileId": "a81bc81b-dead-4e5d-abff-90865d1e13b1"}),
        ]
    )

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_pass(
        test_table=test_table,
        contract_yaml_str=f"""
            columns:
              - name: country
                checks:
                  - aggregate:
                      function: min_length
                      threshold:
                        must_be: 2
        """,
    )
    check_result: CheckResult = contract_verification_result.check_results[0]
    assert get_diagnostic_value(check_result, "min_length") == 2


def test_aggregate_function_max_length(data_source_test_helper: DataSourceTestHelper):
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    data_source_test_helper.enable_soda_cloud_mock(
        [
            MockResponse(status_code=200, json_object={"fileId": "a81bc81b-dead-4e5d-abff-90865d1e13b1"}),
        ]
    )

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_pass(
        test_table=test_table,
        contract_yaml_str=f"""
            columns:
              - name: country
                checks:
                  - aggregate:
                      function: max_length
                      threshold:
                        must_be: 3
        """,
    )
    check_result: CheckResult = contract_verification_result.check_results[0]
    assert get_diagnostic_value(check_result, "max_length") == 3


def test_aggregate_function_avg_length(data_source_test_helper: DataSourceTestHelper):
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    data_source_test_helper.enable_soda_cloud_mock(
        [
            MockResponse(status_code=200, json_object={"fileId": "a81bc81b-dead-4e5d-abff-90865d1e13b1"}),
        ]
    )

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_pass(
        test_table=test_table,
        contract_yaml_str=f"""
            columns:
              - name: country
                checks:
                  - aggregate:
                      function: avg_length
                      threshold:
                        must_be_less_than: 2.3
        """,
    )
    check_result: CheckResult = contract_verification_result.check_results[0]
    result_value = get_diagnostic_value(check_result, "avg_length")
    assert (pytest.approx(result_value) == 2.2) or (result_value == 2)  # some DBs will return ints


def test_aggregate_function_avg_length_alt(data_source_test_helper: DataSourceTestHelper):
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    data_source_test_helper.enable_soda_cloud_mock(
        [
            MockResponse(status_code=200, json_object={"fileId": "a81bc81b-dead-4e5d-abff-90865d1e13b1"}),
        ]
    )

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_pass(
        test_table=test_table,
        contract_yaml_str=f"""
            columns:
              - name: country
                checks:
                  - aggregate:
                      function: avgLength
                      threshold:
                        must_be_less_than: 2.3
        """,
    )
    # The platform will generate 'avglength' instead of 'avg_length', check to make sure this is supported
    check_result: CheckResult = contract_verification_result.check_results[0]
    result_value = get_diagnostic_value(check_result, "avglength")  # nb avgLength becomes avglength in results
    assert (pytest.approx(result_value) == 2.2) or (result_value == 2)  # some DBs will return ints


def test_aggregate_function_avg_with_missing(data_source_test_helper: DataSourceTestHelper):
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_pass(
        test_table=test_table,
        contract_yaml_str=f"""
            columns:
              - name: age_wm
                missing_values: [-1]
                checks:
                  - aggregate:
                      function: avg
                      threshold:
                        must_be: 5
        """,
    )
    check_result: CheckResult = contract_verification_result.check_results[0]
    assert get_diagnostic_value(check_result, "avg") == 5


def test_aggregate_function_avg_with_invalid(data_source_test_helper: DataSourceTestHelper):
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_pass(
        test_table=test_table,
        contract_yaml_str=f"""
            columns:
              - name: age_wi
                missing_values: [999]
                checks:
                  - aggregate:
                      function: avg
                      threshold:
                        must_be: 5
        """,
    )
    check_result: CheckResult = contract_verification_result.check_results[0]
    assert get_diagnostic_value(check_result, "avg") == 5


def test_aggregate_function_sum_with_filter(data_source_test_helper: DataSourceTestHelper):
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    quoted_country_column_name: str = data_source_test_helper.quote_column("country")

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_pass(
        test_table=test_table,
        contract_yaml_str=f"""
            columns:
              - name: age
                checks:
                  - aggregate:
                      filter: |
                        {quoted_country_column_name} = 'BE'
                      function: sum
                      threshold:
                        must_be: 10
        """,
    )
    check_result: CheckResult = contract_verification_result.check_results[0]
    assert get_diagnostic_value(check_result, "sum") == 10


def test_aggregate_function_unsupported(data_source_test_helper: DataSourceTestHelper):
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_fail(
        test_table=test_table,
        contract_yaml_str=f"""
            columns:
              - name: age
                checks:
                  - aggregate:
                      function: xyz
                      threshold:
                        must_be: 0
        """,
    )
    assert "Aggregate function 'xyz' is not supported on" in contract_verification_result.get_errors_str()


def test_aggregate_function_avg_warn(data_source_test_helper: DataSourceTestHelper):
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    data_source_test_helper.enable_soda_cloud_mock(
        [
            MockResponse(status_code=200, json_object={"fileId": "a81bc81b-dead-4e5d-abff-90865d1e13b1"}),
        ]
    )

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_warn(
        test_table=test_table,
        contract_yaml_str=f"""
            columns:
              - name: age
                checks:
                  - aggregate:
                      function: avg
                      threshold:
                        must_be: 6
                        level: warn
        """,
    )
    check_result: CheckResult = contract_verification_result.check_results[0]
    assert get_diagnostic_value(check_result, "avg") == 5

    soda_core_insert_scan_results_command = data_source_test_helper.soda_cloud.requests[1].json
    check_json: dict = soda_core_insert_scan_results_command["checks"][0]
    assert check_json["diagnostics"]["v4"] == {"type": "aggregate", "datasetRowsTested": 5, "checkRowsTested": 5}


def test_aggregate_functions_on_same_column_are_measured_separately(
    data_source_test_helper: DataSourceTestHelper,
):
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_pass(
        test_table=test_table,
        contract_yaml_str=f"""
            columns:
              - name: age
                checks:
                  - aggregate:
                      qualifier: min_age
                      function: min
                      threshold:
                        must_be: 0
                  - aggregate:
                      qualifier: max_age
                      function: max
                      threshold:
                        must_be: 10
        """,
    )
    min_check_result: CheckResult = contract_verification_result.check_results[0]
    max_check_result: CheckResult = contract_verification_result.check_results[1]
    assert get_diagnostic_value(min_check_result, "min") == 0
    assert get_diagnostic_value(max_check_result, "max") == 10


# `age` holds 5, NULL, 0, NULL, 10 — so min is 0, max is 10 and sum is 15 over the three non-null
# values. min/max were absent from this module entirely, which left them asserted nowhere for any data
# source; sum was only covered in its filtered variant. All three matter for a source whose translator
# has to render each aggregate separately.


def test_aggregate_function_min(data_source_test_helper: DataSourceTestHelper):
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_pass(
        test_table=test_table,
        contract_yaml_str="""
            columns:
              - name: age
                checks:
                  - aggregate:
                      function: min
                      threshold:
                        must_be: 0
        """,
    )
    check_result: CheckResult = contract_verification_result.check_results[0]
    assert get_diagnostic_value(check_result, "min") == 0


def test_aggregate_function_max(data_source_test_helper: DataSourceTestHelper):
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_pass(
        test_table=test_table,
        contract_yaml_str="""
            columns:
              - name: age
                checks:
                  - aggregate:
                      function: max
                      threshold:
                        must_be: 10
        """,
    )
    check_result: CheckResult = contract_verification_result.check_results[0]
    assert get_diagnostic_value(check_result, "max") == 10


def test_aggregate_function_sum(data_source_test_helper: DataSourceTestHelper):
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_pass(
        test_table=test_table,
        contract_yaml_str="""
            columns:
              - name: age
                checks:
                  - aggregate:
                      function: sum
                      threshold:
                        must_be: 15
        """,
    )
    check_result: CheckResult = contract_verification_result.check_results[0]
    assert get_diagnostic_value(check_result, "sum") == 15


def test_aggregate_function_max_with_filter(data_source_test_helper: DataSourceTestHelper):
    """A filtered aggregate on a function other than sum — the filter and the null guard combine."""
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)
    quoted_country_column_name: str = data_source_test_helper.quote_column("country")

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_pass(
        test_table=test_table,
        contract_yaml_str=f"""
            columns:
              - name: age
                checks:
                  - aggregate:
                      function: max
                      filter: |
                        {quoted_country_column_name} = 'USA'
                      threshold:
                        must_be: 5
        """,
    )
    check_result: CheckResult = contract_verification_result.check_results[0]
    assert get_diagnostic_value(check_result, "max") == 5


def test_aggregate_function_on_text_column_is_not_evaluated(data_source_test_helper: DataSourceTestHelper):
    """max on a text column is skipped instead of aborting the whole verification.

    The aggregate value went through float(), so text raised out of the aggregation query and took
    down every other check sharing that query.
    """
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    contract_verification_result: ContractVerificationResult = data_source_test_helper.verify_contract(
        test_table=test_table,
        contract_yaml_str=f"""
            columns:
              - name: country
                checks:
                  - aggregate:
                      function: max
                      threshold:
                        must_be: 1
              - name: age
                checks:
                  - aggregate:
                      function: avg
                      threshold:
                        must_be: 5
        """,
    ).contract_verification_results[0]

    max_check_result, avg_check_result = contract_verification_result.check_results
    assert max_check_result.outcome == CheckOutcome.NOT_EVALUATED
    assert max_check_result.threshold_value is None
    assert avg_check_result.outcome == CheckOutcome.PASSED
    assert (
        "Aggregate function 'max' returned str 'USA', not a finite number"
        in contract_verification_result.get_errors_str()
    )


def test_aggregate_sum_excludes_missing_and_invalid_rows(data_source_test_helper: DataSourceTestHelper):
    """Rows that are missing or invalid do not contribute to the aggregate.

    End-to-end version of the #3048 reproduction (reported by
    @dennis123dennis): with ``missing_values: [-1]`` and
    ``invalid_values: [99]``, the sum over (10, -1, 99) must be 10, not
    108. The filter used to be ``NOT(missing AND invalid)``, which only
    excludes a row that is both at once, so both sentinel values leaked
    into the aggregate. Complements the SQL-generation unit tests in
    ``tests/unit/check_types/impl/test_aggregate_check_impl.py``; the
    integration-test approach follows the complementary coverage in
    #3077 by @longbuivan.
    """
    test_table = data_source_test_helper.ensure_test_table(
        TestTableSpecification.builder()
        .table_purpose("aggregate_missing_invalid")
        .column_integer("balance")
        .rows(rows=[(10,), (-1,), (99,)])
        .build()
    )

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_pass(
        test_table=test_table,
        contract_yaml_str="""
            columns:
              - name: balance
                missing_values: [-1]
                invalid_values: [99]
                checks:
                  - aggregate:
                      qualifier: sum
                      function: sum
                      threshold:
                        must_be: 10
                  - aggregate:
                      qualifier: avg
                      function: avg
                      threshold:
                        must_be: 10
        """,
    )
    sum_result, avg_result = contract_verification_result.check_results
    assert get_diagnostic_value(sum_result, "sum") == 10
    assert get_diagnostic_value(avg_result, "avg") == 10
