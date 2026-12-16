"""
Unit tests for YAML variable parsing and resolution.
"""

import duckdb
import pytest
from helpers.test_functions import dedent_and_strip
from helpers.yaml_parsing_helpers import parse_contract
from soda_core.cli.exit_codes import ExitCode
from soda_core.cli.handlers.contract import handle_test_contract
from soda_core.common.exceptions import InvalidArgumentException
from soda_core.common.logs import Logs
from soda_core.common.yaml import ContractYamlSource
from soda_core.contracts.api import publish_api
from soda_core.contracts.api import test_contract as validate_contract  # not a test of this module
from soda_core.contracts.api import verify_api
from soda_core.contracts.contract_verification import ContractVerificationSession
from soda_core.contracts.impl.contract_yaml import ContractYaml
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


def _parse_contract_with_env_vars(yaml_str: str, use_env_vars: bool) -> ContractYaml:
    contract_yaml_source = ContractYamlSource.from_str(yaml_str=dedent_and_strip(yaml_str))
    contract_yaml_source.use_env_vars = use_env_vars
    return ContractYaml.parse(yaml_source=contract_yaml_source, provided_variable_values={})


def test_variables_env_not_resolved_by_default(env_vars: dict):
    """A contract cannot read the environment of the process verifying it unless the caller opts in."""
    env_vars["MY_VAR"] = "test_value"

    logs = Logs()
    try:
        contract_yaml = parse_contract(_ENV_FILTER_CONTRACT)

        assert contract_yaml.filter == "status = '${env.MY_VAR}'"
        error_str = logs.get_errors_str()
        assert "Environment variable 'MY_VAR' was not resolved: resolving environment variables is off" in error_str
        # A bare parse, as for a contract going to a runner or another kind, has no switch to name.
        assert "--use-env-vars" not in error_str
        assert "test_value" not in error_str
    finally:
        logs.close()


def test_variables_env_resolution_when_enabled(env_vars: dict):
    """use_env_vars turns ${env.*} resolution in contract fields on."""
    env_vars["MY_VAR"] = "test_value"

    logs = Logs()
    try:
        contract_yaml = _parse_contract_with_env_vars(_ENV_FILTER_CONTRACT, use_env_vars=True)

        assert contract_yaml.filter == "status = 'test_value'"
        assert not logs.has_errors
    finally:
        logs.close()


def test_variable_default_never_resolves_env(env_vars: dict):
    """use_env_vars covers contract fields only: a variable default still cannot read the environment."""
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
        contract_yaml = _parse_contract_with_env_vars(yaml_str, use_env_vars=True)

        assert "test_value" not in contract_yaml.filter
        error_str = logs.get_errors_str()
        assert "Environment variable 'MY_VAR' was not resolved" in error_str
        assert "Variable defaults never resolve environment variables" in error_str
        assert "--use-env-vars" not in error_str
    finally:
        logs.close()


def test_unset_env_var_is_an_error_when_enabled(env_vars: dict):
    """An opted-in contract must not lose its filter to a variable that is not set."""
    env_vars.pop("MY_VAR", None)

    logs = Logs()
    try:
        _parse_contract_with_env_vars(_ENV_FILTER_CONTRACT, use_env_vars=True)

        assert "Environment variable 'MY_VAR' is not set" in logs.get_errors_str()
    finally:
        logs.close()


def _write_env_contract(tmp_path) -> str:
    contract_path = tmp_path / "contract.yml"
    contract_path.write_text(dedent_and_strip(_ENV_FILTER_CONTRACT))
    return str(contract_path)


def test_test_contract_resolves_env_only_with_use_env_vars(env_vars: dict, tmp_path):
    env_vars["MY_VAR"] = "test_value"
    contract_file_path = _write_env_contract(tmp_path)

    without_flag = validate_contract(contract_file_path=contract_file_path)
    assert without_flag.has_errors
    # A local caller can turn it on, so its error says how.
    assert "--use-env-vars" in without_flag.get_errors_str()
    assert not validate_contract(contract_file_path=contract_file_path, use_env_vars=True).has_errors


def test_use_env_vars_does_not_stay_on_a_reused_source(env_vars: dict, tmp_path):
    env_vars["MY_VAR"] = "test_value"
    contract_yaml_source = ContractYamlSource.from_file_path(_write_env_contract(tmp_path))

    def verify(**kwargs):
        return ContractVerificationSession.execute(
            contract_yaml_sources=[contract_yaml_source], only_validate_without_execute=True, **kwargs
        )

    assert not verify(use_env_vars=True).has_errors
    assert verify().has_errors


def test_cli_test_contract_resolves_env_only_with_flag(env_vars: dict, tmp_path):
    env_vars["MY_VAR"] = "test_value"
    contract_file_path = _write_env_contract(tmp_path)

    assert handle_test_contract(contract_file_path, {}) == ExitCode.LOG_ERRORS
    assert handle_test_contract(contract_file_path, {}, use_env_vars=True) == ExitCode.OK


def test_use_env_vars_is_refused_on_a_runner(tmp_path):
    """The runner has its own environment, so resolving against this process would verify another contract."""
    with pytest.raises(InvalidArgumentException, match="use_env_vars works only for a local verification"):
        ContractVerificationSession.execute(
            contract_yaml_sources=[ContractYamlSource.from_file_path(_write_env_contract(tmp_path))],
            soda_cloud_use_runner=True,
            use_env_vars=True,
        )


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


def test_verify_contract_locally_resolves_env_only_with_use_env_vars(env_vars: dict, tmp_path):
    """Through the public verify API, against DuckDB, so the flag has to travel all the way to the parse."""
    env_vars["MY_ID"] = "2"
    contract_path = tmp_path / "contract.yml"
    contract_path.write_text(dedent_and_strip(_ENV_ORDERS_CONTRACT))

    def verify(**kwargs):
        connection = duckdb.connect(":memory:")
        connection.execute("CREATE TABLE main.orders (id INTEGER)")
        connection.execute("INSERT INTO main.orders VALUES (1), (2)")
        data_source = DuckDBDataSourceImpl.from_existing_cursor(connection, name="ds")
        return verify_api.verify_contract_locally(
            contract_file_path=str(contract_path), data_sources=[data_source], **kwargs
        )

    without_flag = verify()
    assert without_flag.has_errors
    assert "Environment variable 'MY_ID' was not resolved" in without_flag.get_errors_str()

    with_flag = verify(use_env_vars=True)
    assert not with_flag.has_errors
    assert with_flag.is_passed


def test_publish_contract_resolves_env_only_with_use_env_vars(env_vars: dict, tmp_path):
    """Through the public publish API. Without a Soda Cloud file nothing is uploaded and the run has that error, but
    the contract is parsed first, with or without its environment variables."""
    env_vars["MY_VAR"] = "test_value"
    contract_file_path = _write_env_contract(tmp_path)

    def env_errors(**kwargs) -> list[str]:
        result = publish_api.publish_contract(contract_file_path, None, **kwargs)
        return [error for error in result.logs.get_errors() if "MY_VAR" in error]

    without_flag = env_errors()
    assert len(without_flag) == 1
    assert "--use-env-vars" in without_flag[0]

    assert env_errors(use_env_vars=True) == []
