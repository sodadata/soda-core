"""
Unit tests for YAML variable parsing and resolution.
"""

import logging

import duckdb
import pytest
from helpers.scope_test_kinds import SCOPE_UNSUPPORTED_KIND
from helpers.test_functions import dedent_and_strip
from helpers.yaml_parsing_helpers import parse_contract
from soda_core.check_collections.session import execute_check_collections
from soda_core.cli.exit_codes import ExitCode
from soda_core.cli.handlers.contract import handle_test_contract
from soda_core.common.logs import Logs
from soda_core.common.yaml import ContractYamlSource
from soda_core.contracts.api import publish_api
from soda_core.contracts.api import test_contract as validate_contract  # not a test of this module
from soda_core.contracts.api import verify_api
from soda_duckdb.common.data_sources.duckdb_data_source import DuckDBDataSourceImpl


def test_variables_in_dataset_name():
    """Test that ${var.prefix} in dataset name is resolved."""
    yaml_str = """
        dataset: ${var.prefix}/db/schema/table
        variables:
          prefix:
            type: string
            default: myapp
        columns:
          - name: id
            data_type: integer
    """
    contract_yaml = parse_contract(yaml_str, variables={"prefix": "myapp"})

    assert contract_yaml.dataset == "myapp/db/schema/table"


def test_variables_in_column_checks():
    """Test that variables in check filters are resolved (as strings in YAML)."""
    yaml_str = """
        dataset: ds/db/schema/table
        variables:
          status_filter:
            type: string
            default: draft
        columns:
          - name: amount
            data_type: numeric
            checks:
              - aggregate:
                  function: sum
                  filter: status = '${var.status_filter}'
                  threshold:
                    must_be_greater_than: 0
    """
    contract_yaml = parse_contract(yaml_str, variables={"status_filter": "active"})

    # Verify the variable was resolved to the runtime value, not the default
    assert contract_yaml.resolved_variable_values.get("status_filter") == "active"
    # Verify the variable is actually substituted in the check's filter field
    check_yaml = contract_yaml.columns[0].check_yamls[0]
    assert check_yaml.filter == "status = 'active'"


def test_variables_in_filter():
    """Test that variables in filters are resolved."""
    yaml_str = """
        dataset: ds/db/schema/table
        variables:
          env:
            type: string
            default: dev
        filter: "environment = '${var.env}'"
        columns:
          - name: id
            data_type: integer
    """
    contract_yaml = parse_contract(yaml_str, variables={"env": "prod"})

    assert contract_yaml.filter == "environment = 'prod'"


def test_variables_resolved_as_strings():
    """Test that string runtime variable values are stored as strings.

    When the provided value is a string, ``resolved_variable_values`` holds
    that string.  Note: string values cannot be used in YAML threshold fields
    because ``ThresholdYaml.read_number_opt`` only accepts YAML numbers.
    To substitute a variable into a numeric threshold, pass an ``int`` or
    ``float`` as the variable value (``VariableResolver`` returns it as-is
    when the whole YAML scalar is exactly ``${var.x}``).
    """
    yaml_str = """
        dataset: ds/db/schema/table
        variables:
          count:
            type: number
            default: 100
        columns:
          - name: id
            data_type: integer
    """
    contract_yaml = parse_contract(yaml_str, variables={"count": "250"})

    # Runtime values are stored as-is (strings), not coerced at parse time
    resolved_value = contract_yaml.resolved_variable_values.get("count")
    assert resolved_value == "250"
    assert isinstance(resolved_value, str)


def test_required_variable_without_value_logs_error():
    """Test that a declared required variable with no runtime value logs an error."""
    logs = Logs()
    try:
        yaml_str = """
            dataset: ds/db/schema/table
            variables:
              required_var:
                type: string
                required: true
            columns:
              - name: id
                data_type: integer
        """
        # Don't provide required_var
        parse_contract(yaml_str, variables={})

        # Verify error was logged
        error_str = logs.get_errors_str()
        assert "required_var" in error_str, f"Expected 'required_var' in error message: {error_str}"
    finally:
        logs.close()


_ENV_FILTER_CONTRACT = """
    dataset: ds/db/schema/table
    filter: "status = '${env.MY_VAR}'"
    columns:
      - name: id
        data_type: integer
"""

USE_ENV_VARS = "SODA_CONTRACT_USE_ENV_VARS"


def test_variables_env_not_resolved_by_default(env_vars: dict):
    """A contract cannot read the environment of the process verifying it unless that environment opts in."""
    env_vars.pop(USE_ENV_VARS, None)
    env_vars["MY_VAR"] = "test_value"

    logs = Logs()
    try:
        contract_yaml = parse_contract(_ENV_FILTER_CONTRACT)

        assert contract_yaml.filter == "status = '${env.MY_VAR}'"
        error_str = logs.get_errors_str()
        assert "Environment variable 'MY_VAR' was not resolved: resolving environment variables is off" in error_str
        assert "set the environment variable SODA_CONTRACT_USE_ENV_VARS=true" in error_str
        assert "test_value" not in error_str
        assert not _use_env_vars_warnings(logs)
    finally:
        logs.close()


def _use_env_vars_warnings(logs: Logs) -> list[str]:
    return [
        record.getMessage()
        for record in logs.get_log_records()
        if record.levelno == logging.WARNING and USE_ENV_VARS in record.getMessage()
    ]


@pytest.mark.parametrize("value", ["true", "True", "1", "yes", " on "])
def test_variables_env_resolution_when_enabled(env_vars: dict, value: str):
    """SODA_CONTRACT_USE_ENV_VARS turns ${env.*} resolution in contract fields on, and says so with a warning."""
    env_vars[USE_ENV_VARS] = value
    env_vars["MY_VAR"] = "test_value"

    logs = Logs()
    try:
        contract_yaml = parse_contract(_ENV_FILTER_CONTRACT)

        assert contract_yaml.filter == "status = 'test_value'"
        assert not logs.has_errors
        warnings = _use_env_vars_warnings(logs)
        assert len(warnings) == 1
        assert "SODA_CONTRACT_USE_ENV_VARS is on" in warnings[0]
        assert "security risk" in warnings[0]
    finally:
        logs.close()


@pytest.mark.parametrize("value", ["false", "0", "no", "", "enabled"])
def test_variables_env_not_resolved_unless_the_switch_is_true(env_vars: dict, value: str):
    """Anything but a true value, an unrecognised one included, leaves it off."""
    env_vars[USE_ENV_VARS] = value
    env_vars["MY_VAR"] = "test_value"

    logs = Logs()
    try:
        contract_yaml = parse_contract(_ENV_FILTER_CONTRACT)

        assert contract_yaml.filter == "status = '${env.MY_VAR}'"
        assert "Environment variable 'MY_VAR' was not resolved" in logs.get_errors_str()
        assert not _use_env_vars_warnings(logs)
    finally:
        logs.close()


def test_variable_default_never_resolves_env(env_vars: dict):
    """The switch covers contract fields only: a variable default still cannot read the environment."""
    env_vars[USE_ENV_VARS] = "true"
    env_vars["MY_VAR"] = "test_value"

    yaml_str = """
        dataset: ds/db/schema/table
        variables:
          status:
            default: ${env.MY_VAR}
        filter: "status = '${var.status}'"
        columns:
          - name: id
            data_type: integer
    """
    logs = Logs()
    try:
        contract_yaml = parse_contract(yaml_str)

        assert "test_value" not in contract_yaml.filter
        error_str = logs.get_errors_str()
        assert "Environment variable 'MY_VAR' was not resolved" in error_str
        assert "Variable defaults never resolve environment variables" in error_str
        assert "SODA_CONTRACT_USE_ENV_VARS=true" not in error_str
    finally:
        logs.close()


def test_unset_env_var_is_an_error_when_enabled(env_vars: dict):
    """A contract that may resolve them must not lose its filter to a variable that is not set."""
    env_vars[USE_ENV_VARS] = "true"
    env_vars.pop("MY_VAR", None)

    logs = Logs()
    try:
        parse_contract(_ENV_FILTER_CONTRACT)

        assert "Environment variable 'MY_VAR' is not set" in logs.get_errors_str()
    finally:
        logs.close()


def _write_env_contract(tmp_path) -> str:
    contract_path = tmp_path / "contract.yml"
    contract_path.write_text(dedent_and_strip(_ENV_FILTER_CONTRACT))
    return str(contract_path)


def test_test_contract_resolves_env_only_with_the_switch(env_vars: dict, tmp_path):
    env_vars.pop(USE_ENV_VARS, None)
    env_vars["MY_VAR"] = "test_value"
    contract_file_path = _write_env_contract(tmp_path)

    switched_off = validate_contract(contract_file_path=contract_file_path)
    assert switched_off.has_errors
    assert "SODA_CONTRACT_USE_ENV_VARS=true" in switched_off.get_errors_str()
    assert handle_test_contract(contract_file_path, {}) == ExitCode.LOG_ERRORS

    env_vars[USE_ENV_VARS] = "true"
    assert not validate_contract(contract_file_path=contract_file_path).has_errors
    assert handle_test_contract(contract_file_path, {}) == ExitCode.OK


_ENV_ORDERS_CONTRACT = """
    dataset: ds/main/orders
    filter: "id = ${env.MY_ID}"
    columns:
      - name: id
    checks:
      - row_count:
          threshold:
            must_be: 1
"""


def test_verify_contract_locally_resolves_env_only_with_the_switch(env_vars: dict, tmp_path):
    """Through the public verify API, against DuckDB."""
    env_vars.pop(USE_ENV_VARS, None)
    env_vars["MY_ID"] = "2"
    contract_path = tmp_path / "contract.yml"
    contract_path.write_text(dedent_and_strip(_ENV_ORDERS_CONTRACT))

    def verify():
        connection = duckdb.connect(":memory:")
        connection.execute("CREATE TABLE main.orders (id INTEGER)")
        connection.execute("INSERT INTO main.orders VALUES (1), (2)")
        data_source = DuckDBDataSourceImpl.from_existing_cursor(connection, name="ds")
        return verify_api.verify_contract_locally(contract_file_path=str(contract_path), data_sources=[data_source])

    switched_off = verify()
    assert switched_off.has_errors
    assert "Environment variable 'MY_ID' was not resolved" in switched_off.get_errors_str()

    env_vars[USE_ENV_VARS] = "true"
    switched_on = verify()
    assert not switched_on.has_errors
    assert switched_on.is_passed


def test_publish_contract_resolves_env_only_with_the_switch(env_vars: dict, tmp_path):
    """Through the public publish API. Without a Soda Cloud file nothing is uploaded and the run has that error, but
    the contract is parsed first, with or without its environment variables."""
    env_vars.pop(USE_ENV_VARS, None)
    env_vars["MY_VAR"] = "test_value"
    contract_file_path = _write_env_contract(tmp_path)

    def env_errors() -> list[str]:
        result = publish_api.publish_contract(contract_file_path, None)
        return [error for error in result.logs.get_errors() if "MY_VAR" in error]

    switched_off = env_errors()
    assert len(switched_off) == 1
    assert "SODA_CONTRACT_USE_ENV_VARS=true" in switched_off[0]

    env_vars[USE_ENV_VARS] = "true"
    assert env_errors() == []


def test_another_kind_resolves_env_only_with_the_switch(env_vars: dict, tmp_path):
    """A kind that parses with ContractYaml, as a data standard does, run the way its API runs it: through the
    session, without a Logs of the caller. Off, the file ends in ERROR and no query runs with the placeholder."""
    env_vars.pop(USE_ENV_VARS, None)
    env_vars["MY_ID"] = "2"
    yaml_str = f"kind: {SCOPE_UNSUPPORTED_KIND}\n" + dedent_and_strip(_ENV_ORDERS_CONTRACT)

    def verify():
        connection = duckdb.connect(":memory:")
        connection.execute("CREATE TABLE main.orders (id INTEGER)")
        connection.execute("INSERT INTO main.orders VALUES (1), (2)")
        return execute_check_collections(
            yaml_sources=[ContractYamlSource.from_str(yaml_str=yaml_str)],
            data_source_impl=DuckDBDataSourceImpl.from_existing_cursor(connection, name="ds"),
            expected_kinds={SCOPE_UNSUPPORTED_KIND},
        )

    switched_off = verify()
    assert switched_off.has_errors
    assert "Environment variable 'MY_ID' was not resolved" in switched_off.get_errors_str()
    assert [check_result for result in switched_off.results for check_result in result.check_results] == []

    env_vars[USE_ENV_VARS] = "true"
    switched_on = verify()
    assert not switched_on.has_errors
    assert switched_on.is_passed
    assert any(USE_ENV_VARS in line for line in switched_on.get_logs())
