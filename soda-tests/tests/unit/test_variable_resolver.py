from textwrap import dedent
from typing import Optional

from soda_core.common.logs import Logs
from soda_core.common.yaml import VariableResolver


def resolve(template: str, variables: Optional[dict] = None):
    template_str_dedented = dedent(template).strip()
    return VariableResolver.resolve(source_text=template_str_dedented, variable_values=variables)


def test_variable():
    assert "host: test.soda.io" == resolve(
        template="""
            host: ${var.HOST}
        """,
        variables={"HOST": "test.soda.io"},
    )


def test_variable_with_spaces():
    assert "host: test.soda.io" == resolve(
        template="""
            host: ${  var.HOST }
        """,
        variables={"HOST": "test.soda.io"},
    )


def test_variable_env_var(env_vars: dict):
    env_vars["HOST"] = "test.soda.io"

    assert "host: test.soda.io" == resolve(
        template="""
            host: ${env.HOST}
        """,
        variables=None,
    )


def test_variable_not_found(env_vars: dict):
    env_vars["HOST"] = "test.soda.io"

    assert "host: ${var.HOST}" == resolve(
        template="""
            host: ${var.HOST}
        """,
        variables=None,
    )


def test_env_var_not_found(env_vars: dict):
    assert "host: ${env.HOST}" == resolve(
        template="""
            host: ${env.HOST}
        """,
        variables={"HOST": "test.soda.io"},
    )


def test_unknown_variable_namespace_logs_an_error(logs: Logs):
    # A typo'd namespace (${vars.min_amount} for ${var.min_amount}) used to resolve to None
    # with no log, silently dropping e.g. a valid_min bound. Embedded in a
    # string the literal stayed, also with no log.
    assert VariableResolver.resolve(source_text="${vars.min_amount}", variable_values={"min_amount": "5"}) is None
    assert "unknown namespace 'vars'" in logs.get_errors_str()
    assert (
        VariableResolver.resolve(source_text="amount > ${vars.min_amount}", variable_values={"min_amount": "5"})
        == "amount > ${vars.min_amount}"
    )
    assert len(logs.get_errors()) == 2


def test_set_env_var_logs_no_error(env_vars: dict, logs: Logs):
    env_vars["REGION"] = "eu"
    assert "region = 'eu'" == resolve(template="region = '${env.REGION}'")
    env_vars["REGION"] = ""
    assert "region = ''" == resolve(template="region = '${env.REGION}'")
    assert logs.get_errors_str() == ""
