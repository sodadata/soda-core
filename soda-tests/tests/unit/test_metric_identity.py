from helpers.data_source_test_helper import DataSourceTestHelper
from helpers.test_table import TestTableSpecification
from soda_core.contracts.contract_verification import CheckOutcome, ContractVerificationResult

test_table_specification = (
    TestTableSpecification.builder()
    .table_purpose("metric_identity")
    .column_integer("id")
    .rows(
        rows=[
            (1,),
            (2,),
            (3,),
        ]
    )
    .build()
)


def test_metric_identity_row_count(data_source_test_helper: DataSourceTestHelper):
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_pass(
        test_table=test_table,
        contract_yaml_str=f"""
            columns:
                - name: id
                  checks:
                    - row_count:
                    - row_count:
                        name: "This custom name should not affect metric identity"
                        qualifier: "custom"
            checks:
                - row_count:
                - row_count:
                    name: "This custom name should not affect metric identity"
                    qualifier: "custom"

        """,
    )
    # Only one metric for row counts should be created.
    assert len(contract_verification_result.measurements) == 1


def test_metric_identity_invalid_count(data_source_test_helper: DataSourceTestHelper):
    test_table = data_source_test_helper.ensure_test_table(test_table_specification)

    contract_verification_result: ContractVerificationResult = data_source_test_helper.assert_contract_pass(
        test_table=test_table,
        contract_yaml_str=f"""
            columns:
                - name: id
                  invalid_values: [10]
                  checks:
                    - invalid:
                    - invalid:
                        qualifier: "custom"
                        name: "This custom name should not affect metric identity"
        """,
    )
    # row_count, invalid_count, and missing_count
    assert len(contract_verification_result.measurements) == 3


def test_metric_identity_distinguishes_missing_value_list_boundaries(data_source_test_helper: DataSourceTestHelper):
    # [12, 3] and [1, 23] used to hash to the same metric identity, so the
    # second check was deduplicated onto the first one's measurement and
    # passed when it should have failed.
    specification = (
        TestTableSpecification.builder()
        .table_purpose("metric_identity_list_boundaries")
        .column_integer("age")
        .rows(rows=[(1,), (23,), (23,), (100,)])
        .build()
    )
    test_table = data_source_test_helper.ensure_test_table(specification)

    result: ContractVerificationResult = data_source_test_helper.assert_contract_fail(
        test_table=test_table,
        contract_yaml_str="""
            columns:
                - name: age
                  checks:
                    - missing:
                        qualifier: a
                        missing_values: [12, 3]
                        threshold:
                          must_be: 0
                    - missing:
                        qualifier: b
                        missing_values: [1, 23]
                        threshold:
                          must_be: 0
        """,
    )

    assert [check_result.diagnostic_metric_values["missing_count"] for check_result in result.check_results] == [0, 3]
    outcomes = [check_result.outcome for check_result in result.check_results]
    assert outcomes == [CheckOutcome.PASSED, CheckOutcome.FAILED]
