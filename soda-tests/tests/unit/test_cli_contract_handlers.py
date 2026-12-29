import pathlib
from unittest.mock import MagicMock, PropertyMock, patch

import pytest
from soda_core.cli.exit_codes import ExitCode
from soda_core.cli.handlers.contract import (
    handle_fetch_contract,
    handle_publish_contract,
    handle_test_contract,
    handle_verify_contract,
)
from soda_core.cli.handlers.dependencies import resolve_soda_cloud_for_failure_report
from soda_core.cli.handlers.scan import run_scan
from soda_core.common.exceptions import ResultsRejectedBySodaCloudException, SodaCloudException
from soda_core.common.logs import Logs
from soda_core.contracts.contract_publication import (
    ContractPublication,
    ContractPublicationResult,
    ContractPublicationResultList,
)
from soda_core.contracts.contract_verification import ContractVerificationSession


@pytest.mark.parametrize(
    "has_errors, has_failures, has_warnings, cloud_failed, expected_exit_code",
    [
        (False, False, False, False, ExitCode.OK),
        (False, False, True, False, ExitCode.CHECK_WARNINGS),
        (False, True, False, False, ExitCode.CHECK_FAILURES),
        (False, True, True, False, ExitCode.CHECK_FAILURES),
        (True, False, False, False, ExitCode.LOG_ERRORS),
        (True, True, False, False, ExitCode.LOG_ERRORS),
        (False, False, False, True, ExitCode.RESULTS_NOT_SENT_TO_CLOUD),
        (True, True, False, True, ExitCode.RESULTS_NOT_SENT_TO_CLOUD),
    ],
)
@patch("soda_core.contracts.api.verify_api.SodaCloud.from_config")
@patch("soda_core.contracts.api.verify_api.ContractVerificationSession.execute")
def test_handle_verify_contract_exit_codes(
    mock_execute, mock_cloud_client, has_errors, has_failures, has_warnings, cloud_failed, expected_exit_code
):
    mock_contract_result = MagicMock()
    mock_contract_result.sending_results_to_soda_cloud_failed = cloud_failed

    mock_result = MagicMock()
    type(mock_result).has_errors = PropertyMock(return_value=has_errors)
    type(mock_result).is_failed = PropertyMock(return_value=has_failures)
    type(mock_result).is_warned = PropertyMock(return_value=has_warnings)
    mock_result.contract_verification_results = [mock_contract_result]

    mock_execute.return_value = mock_result

    exit_code = handle_verify_contract(
        contract_file_path="contract.yaml",
        dataset_identifier=None,
        data_source_file_paths=["ds.yaml"],
        soda_cloud_file_path="sc.yaml",
        variables={},
        publish=True,
        verbose=False,
        use_runner=False,
        blocking_timeout_in_minutes=10,
        check_paths=None,
        check_selectors=[],
        diagnostics_warehouse_file_path=None,
    )

    assert exit_code == expected_exit_code


def _run_handle_verify_contract():
    # Mirrors the cli.py verify wiring: resolve the reporting channel first, then wrap
    # the bare command in run_scan (the single Cloud-marking site).
    soda_cloud = resolve_soda_cloud_for_failure_report("sc.yaml", {})
    return run_scan(
        soda_cloud,
        lambda logs: handle_verify_contract(
            contract_file_path="contract.yaml",
            dataset_identifier=None,
            data_source_file_paths=["ds.yaml"],
            soda_cloud_file_path="sc.yaml",
            variables={},
            publish=True,
            verbose=False,
            use_runner=True,
            blocking_timeout_in_minutes=10,
            check_paths=None,
            check_selectors=[],
            diagnostics_warehouse_file_path=None,
            logs=logs,
        ),
    )


# Exception-path exit codes: the mocked mark_scan_as_failed return value is the Cloud delivery
# signal that decides exit 3 vs 4. Patching SodaCloud.from_config at its source covers both the
# handler's report client and verify_contract's own.
@patch("soda_core.common.soda_cloud.SodaCloud.from_config")
@patch("soda_core.contracts.api.verify_api.ContractVerificationSession.execute")
def test_handle_verify_contract_early_failure_undelivered_exits_results_not_sent(
    mock_execute, mock_from_config, monkeypatch
):
    """A managed scan whose early failure could NOT be reported to Cloud must exit
    RESULTS_NOT_SENT_TO_CLOUD (4) so the launcher marks the scan failed itself,
    instead of the old LOG_ERRORS (3) that made the job look succeeded."""
    monkeypatch.setenv("SODA_SCAN_ID", "scan-123")
    mock_execute.side_effect = Exception("parse error: invalid YAML")
    mock_from_config.return_value.mark_scan_as_failed.return_value = False

    assert _run_handle_verify_contract() == ExitCode.RESULTS_NOT_SENT_TO_CLOUD


@patch("soda_core.common.soda_cloud.SodaCloud.from_config")
@patch("soda_core.contracts.api.verify_api.ContractVerificationSession.execute")
def test_handle_verify_contract_early_failure_delivered_exits_log_errors(mock_execute, mock_from_config, monkeypatch):
    """A managed scan whose early failure WAS reported to Cloud stays LOG_ERRORS (3):
    Cloud already shows the failure with logs, so the job legitimately completed."""
    monkeypatch.setenv("SODA_SCAN_ID", "scan-123")
    mock_execute.side_effect = Exception("parse error: invalid YAML")
    mock_from_config.return_value.mark_scan_as_failed.return_value = True

    assert _run_handle_verify_contract() == ExitCode.LOG_ERRORS


@patch("soda_core.common.soda_cloud.SodaCloud.from_config")
@patch("soda_core.contracts.api.verify_api.ContractVerificationSession.execute")
def test_handle_verify_contract_early_failure_adhoc_exits_log_errors(mock_execute, mock_from_config, monkeypatch):
    """An ad-hoc run (no SODA_SCAN_ID) has no Cloud scan to update, so an early
    failure exits LOG_ERRORS (3) regardless of Cloud delivery."""
    monkeypatch.delenv("SODA_SCAN_ID", raising=False)
    mock_execute.side_effect = Exception("parse error: invalid YAML")
    mock_from_config.return_value.mark_scan_as_failed.return_value = False

    assert _run_handle_verify_contract() == ExitCode.LOG_ERRORS


@patch("soda_core.common.soda_cloud.SodaCloud.from_config")
@patch("soda_core.contracts.api.verify_api.ContractVerificationSession.execute")
def test_handle_verify_contract_early_failure_marks_scan_failed_exactly_once_with_logs(
    mock_execute, mock_from_config, monkeypatch
):
    """The CLI failure boundary is the single Cloud-marking site for escaped exceptions.
    A second sodaCoreMarkScanFailed (historically sent from the session's pre-reraise
    hook and verify_contract's except arm) re-dispatches the backend's scan-ended
    events — duplicate failed-scan notifications — and re-promotes the scan logs."""
    monkeypatch.setenv("SODA_SCAN_ID", "scan-123")
    mock_execute.side_effect = Exception("parse error: invalid YAML")
    mock_cloud = mock_from_config.return_value
    mock_cloud.mark_scan_as_failed.return_value = True

    assert _run_handle_verify_contract() == ExitCode.LOG_ERRORS

    assert mock_cloud.mark_scan_as_failed.call_count == 1
    _, kwargs = mock_cloud.mark_scan_as_failed.call_args
    assert kwargs.get("logs"), "the single mark must carry the captured log records"


@pytest.mark.parametrize(
    "scan_id, mark_accepted, expected_exit_code",
    [
        # Ad-hoc run: nothing to mark, exit 3 like any other error.
        (None, None, ExitCode.LOG_ERRORS),
        # Managed run: the scan is marked failed with the run's logs, so exit 3.
        ("scan-123", True, ExitCode.LOG_ERRORS),
        # Managed run whose mark Soda Cloud refuses: nothing reached it, so exit 4.
        ("scan-123", False, ExitCode.RESULTS_NOT_SENT_TO_CLOUD),
    ],
)
@patch("soda_core.common.soda_cloud.SodaCloud.from_config")
@patch("soda_core.contracts.api.verify_api.ContractVerificationSession.execute")
def test_handle_verify_contract_results_rejected_by_soda_cloud_is_reported_as_a_failure(
    mock_execute, mock_from_config, monkeypatch, scan_id, mark_accepted, expected_exit_code
):
    """Results Soda Cloud rejected for a customer-caused reason (e.g. an unknown check
    attribute) reach the CLI as ``ResultsRejectedBySodaCloudException`` and are reported like
    any other error the customer has to fix; exit 4 stays for failures on Soda's side."""
    if scan_id:
        monkeypatch.setenv("SODA_SCAN_ID", scan_id)
    else:
        monkeypatch.delenv("SODA_SCAN_ID", raising=False)
    mock_execute.side_effect = ResultsRejectedBySodaCloudException(
        session_result=MagicMock(), rejection_codes=["resource_attribute_not_found"]
    )
    mock_cloud = mock_from_config.return_value
    mock_cloud.mark_scan_as_failed.return_value = mark_accepted

    assert _run_handle_verify_contract() == expected_exit_code

    if scan_id:
        mock_cloud.mark_scan_as_failed.assert_called_once()
        _, kwargs = mock_cloud.mark_scan_as_failed.call_args
        assert kwargs["scan_id"] == scan_id
        assert any("resource_attribute_not_found" in r.getMessage() for r in kwargs["logs"])
    else:
        mock_cloud.mark_scan_as_failed.assert_not_called()


@patch("soda_core.common.soda_cloud.SodaCloud.from_config")
def test_handle_verify_contract_broken_cloud_config_managed_exits_results_not_sent(mock_from_config, monkeypatch):
    """A managed run whose Cloud config can't even build a client has no reporting
    channel at all (resolve_soda_cloud_for_failure_report swallows to None): nothing
    can reach Cloud, so exit RESULTS_NOT_SENT_TO_CLOUD (4) and the launcher's
    fallback marks the scan failed. The real config error still surfaces through the
    boundary because verify_contract re-raises it building its own client."""
    monkeypatch.setenv("SODA_SCAN_ID", "scan-123")
    mock_from_config.side_effect = Exception("broken cloud config")

    assert _run_handle_verify_contract() == ExitCode.RESULTS_NOT_SENT_TO_CLOUD


@patch("soda_core.contracts.api.verify_api.SodaCloud.from_config")
@patch("soda_core.contracts.api.verify_api.ContractVerificationSession.execute")
def test_handle_verify_contract_use_agent_kwarg_deprecated(mock_execute, mock_cloud_client):
    """Backwards-compat: the legacy ``use_agent`` kwarg still works and emits a DeprecationWarning."""
    mock_contract_result = MagicMock()
    mock_contract_result.sending_results_to_soda_cloud_failed = False
    mock_result = MagicMock()
    type(mock_result).has_errors = PropertyMock(return_value=False)
    type(mock_result).is_failed = PropertyMock(return_value=False)
    type(mock_result).is_warned = PropertyMock(return_value=False)
    mock_result.contract_verification_results = [mock_contract_result]
    mock_execute.return_value = mock_result

    with pytest.warns(DeprecationWarning, match="use_agent"):
        exit_code = handle_verify_contract(
            contract_file_path="contract.yaml",
            dataset_identifier=None,
            data_source_file_paths=["ds.yaml"],
            soda_cloud_file_path="sc.yaml",
            variables={},
            publish=True,
            verbose=False,
            use_agent=False,
            blocking_timeout_in_minutes=10,
            check_paths=None,
            check_selectors=[],
            diagnostics_warehouse_file_path=None,
        )

    assert exit_code == ExitCode.OK


@pytest.mark.parametrize(
    "has_errors, cloud_failed, expected_exit_code",
    [
        (False, False, ExitCode.OK),
        (True, False, ExitCode.LOG_ERRORS),
        # (False, True, ExitCode.RESULTS_NOT_SENT_TO_CLOUD),  # TODO: support exit code 4 detection
        # (True, True, ExitCode.RESULTS_NOT_SENT_TO_CLOUD),
    ],
)
@patch.object(ContractPublication, "builder")
def test_handle_publish_contract_exit_codes(mock_builder, has_errors, cloud_failed, expected_exit_code):
    mock_logs = MagicMock(spec=Logs)
    type(mock_logs).has_errors = PropertyMock(return_value=has_errors)

    mock_result_list = ContractPublicationResultList(
        items=[ContractPublicationResult(contract=None)],
        logs=mock_logs,
    )

    mock_builder_instance = MagicMock()
    mock_builder_instance.build.return_value.execute.return_value = mock_result_list
    mock_builder.return_value = mock_builder_instance

    exit_code = handle_publish_contract(
        contract_file_path="contract.yaml",
        soda_cloud_file_path="sc.yaml",
    )

    assert exit_code == expected_exit_code


@pytest.mark.parametrize(
    "has_errors, expected_exit_code",
    [
        (False, ExitCode.OK),
        (True, ExitCode.LOG_ERRORS),
    ],
)
@patch.object(ContractVerificationSession, "execute")
def test_handle_test_contract_exit_codes(mock_execute, has_errors, expected_exit_code):
    mock_result = MagicMock()
    type(mock_result).has_errors = PropertyMock(return_value=has_errors)

    mock_execute.return_value = mock_result

    exit_code = handle_test_contract(
        contract_file_path="contract.yaml",
        variables={},
    )

    assert exit_code == expected_exit_code


def _fetch_contracts(tmp_path, contracts_by_dataset):
    file_paths = [str(tmp_path / f"{name}.yaml") for name in contracts_by_dataset]
    mock_cloud = MagicMock()
    mock_cloud.fetch_contract_for_dataset.side_effect = lambda dataset: contracts_by_dataset[dataset]
    with patch("soda_core.common.soda_cloud.SodaCloud.from_config", return_value=mock_cloud):
        exit_code = handle_fetch_contract(file_paths, list(contracts_by_dataset), "sc.yaml")
    return exit_code, file_paths


def test_handle_fetch_contract_writes_every_contract(tmp_path):
    contracts = {
        "ds/schema/a": "dataset: ds/schema/a\n",
        "ds/schema/b": "dataset: ds/schema/b\n",
        "ds/schema/c": "dataset: ds/schema/c\n",
    }

    exit_code, file_paths = _fetch_contracts(tmp_path, contracts)

    assert exit_code == ExitCode.OK
    for file_path, contract in zip(file_paths, contracts.values()):
        with open(file_path, encoding="utf-8") as contract_file:
            assert contract_file.read() == contract


def test_handle_fetch_contract_failed_fetch_does_not_shift_pairing(tmp_path):
    contracts = {
        "ds/schema/a": None,
        "ds/schema/b": "dataset: ds/schema/b\n",
    }

    exit_code, file_paths = _fetch_contracts(tmp_path, contracts)

    assert exit_code == ExitCode.LOG_ERRORS
    assert not (tmp_path / "ds/schema/a.yaml").exists()
    with open(file_paths[1], encoding="utf-8") as contract_file:
        assert contract_file.read() == contracts["ds/schema/b"]


def test_handle_fetch_contract_all_fetches_failed_is_an_error(tmp_path):
    contracts = {
        "ds/schema/a": None,
        "ds/schema/b": None,
    }

    exit_code, file_paths = _fetch_contracts(tmp_path, contracts)

    assert exit_code == ExitCode.LOG_ERRORS
    for file_path in file_paths:
        assert not pathlib.Path(file_path).exists()


def test_handle_fetch_contract_fetch_error_does_not_stop_other_contracts(tmp_path):
    contracts = {
        "ds/schema/a": SodaCloudException("contract not found"),
        "ds/schema/b": "dataset: ds/schema/b\n",
    }

    def fetch(dataset):
        result = contracts[dataset]
        if isinstance(result, Exception):
            raise result
        return result

    file_paths = [str(tmp_path / "a.yaml"), str(tmp_path / "b.yaml")]
    mock_cloud = MagicMock()
    mock_cloud.fetch_contract_for_dataset.side_effect = fetch
    with patch("soda_core.common.soda_cloud.SodaCloud.from_config", return_value=mock_cloud):
        exit_code = handle_fetch_contract(file_paths, list(contracts), "sc.yaml")

    assert exit_code == ExitCode.LOG_ERRORS
    assert not (tmp_path / "a.yaml").exists()
    assert (tmp_path / "b.yaml").read_text(encoding="utf-8") == contracts["ds/schema/b"]


def test_handle_fetch_contract_write_error_does_not_stop_other_contracts(tmp_path):
    contracts = {
        "ds/schema/a": "dataset: ds/schema/a\n",
        "ds/schema/b": "dataset: ds/schema/b\n",
    }
    blocked_path = tmp_path / "blocked"
    blocked_path.mkdir()
    file_paths = [str(blocked_path), str(tmp_path / "b.yaml")]
    mock_cloud = MagicMock()
    mock_cloud.fetch_contract_for_dataset.side_effect = lambda dataset: contracts[dataset]
    with patch("soda_core.common.soda_cloud.SodaCloud.from_config", return_value=mock_cloud):
        exit_code = handle_fetch_contract(file_paths, list(contracts), "sc.yaml")

    assert exit_code == ExitCode.LOG_ERRORS
    assert (tmp_path / "b.yaml").read_text(encoding="utf-8") == contracts["ds/schema/b"]
