from os.path import dirname, exists
from pathlib import Path
from typing import Dict, Optional

from soda_core.cli.exit_codes import ExitCode
from soda_core.common._deprecation import deprecated_kwarg
from soda_core.common.exceptions import (
    ContractFetchFailedException,
    InvalidArgumentException,
    ScanExecutionFailedException,
    SodaCloudException,
    YamlParserException,
)
from soda_core.common.logging_constants import Emoticons, soda_logger
from soda_core.common.logs import Logs
from soda_core.common.yaml import ContractYamlSource
from soda_core.contracts.api import test_contract, verify_contract
from soda_core.contracts.api.publish_api import publish_contract
from soda_core.contracts.contract_verification import ContractVerificationSessionResult
from soda_core.contracts.impl.check_selector import CheckSelector
from soda_core.contracts.impl.diagnostics_warehouse_files import DiagnosticsWarehouseFiles


def handle_verify_contract(
    contract_file_path: Optional[str],
    dataset_identifier: Optional[str],
    data_source_file_paths: Optional[str],
    soda_cloud_file_path: Optional[str],
    variables: Optional[Dict[str, str]],
    publish: bool,
    verbose: bool,
    use_runner: Optional[bool] = None,
    blocking_timeout_in_minutes: int = 60,
    check_paths: Optional[list[str]] = None,
    check_selectors: Optional[list[CheckSelector]] = None,
    diagnostics_warehouse_file_path: Optional[str] = None,
    metadata_dwh_file_path: Optional[str] = None,
    logs: Optional[Logs] = None,
    **kwargs,
) -> ExitCode:
    """Run a contract verification and map its result to an exit code.

    Failures propagate raw without logging or Cloud reporting here: the CLI
    wiring wraps this command in ``scan.run_scan`` — the single
    Cloud-marking site for escaped exceptions (delivery-aware: exit 3 when
    Cloud has the failure or the run is ad-hoc, 4 when a managed run's failure
    couldn't reach Cloud). The contract launcher does not mark a verify scan
    itself: on an exit above 3 it raises, and its job exits 1.

    A contract that could not be fetched for -d/--dataset raises
    ``ContractFetchFailedException``. It becomes a ``ScanExecutionFailedException``
    here, so ``run_scan`` logs its message without a traceback and reports it.
    A file that fails to parse raises ``YamlParserException`` and is converted
    the same way, and so is an ``InvalidArgumentException``, such as two data
    source files with one name.

    ``logs`` is the wrapper's collector, threaded into the session so every
    construction/verify record lands in the collector the failure report
    captures from.
    """
    use_runner = deprecated_kwarg(kwargs, "use_agent", "use_runner", use_runner)
    if kwargs:
        raise TypeError(f"Unexpected keyword arguments: {sorted(kwargs)}")
    if use_runner is None:
        use_runner = False
    if check_selectors is None:
        check_selectors = []

    dwh_files: Optional[DiagnosticsWarehouseFiles] = None
    if diagnostics_warehouse_file_path or metadata_dwh_file_path:
        dwh_files = DiagnosticsWarehouseFiles(
            primary_path=diagnostics_warehouse_file_path,
            metadata_dwh_file_path=metadata_dwh_file_path,
        )

    try:
        contract_verification_result = verify_contract(
            contract_file_path=contract_file_path,
            dataset_identifier=dataset_identifier,
            data_source_file_path=None,
            data_source_file_paths=data_source_file_paths,
            soda_cloud_file_path=soda_cloud_file_path,
            variables=variables,
            publish=publish,
            verbose=verbose,
            use_runner=use_runner,
            blocking_timeout_in_minutes=blocking_timeout_in_minutes,
            check_paths=check_paths,
            check_selectors=check_selectors,
            dwh_data_source_file_path=dwh_files,
            logs=logs,
        )
    except (ContractFetchFailedException, InvalidArgumentException, YamlParserException) as exc:
        raise ScanExecutionFailedException(str(exc)) from exc

    return interpret_contract_verification_result(contract_verification_result)


def contract_verification_is_not_sent_to_cloud(
    contract_verification_session_result: ContractVerificationSessionResult,
) -> bool:
    return any(
        cr.sending_results_to_soda_cloud_failed
        for cr in contract_verification_session_result.contract_verification_results
    )


def interpret_contract_verification_result(verification_result: ContractVerificationSessionResult) -> ExitCode:
    if contract_verification_is_not_sent_to_cloud(verification_result):
        return ExitCode.RESULTS_NOT_SENT_TO_CLOUD
    elif verification_result.has_errors:
        return ExitCode.LOG_ERRORS
    elif verification_result.is_failed:
        return ExitCode.CHECK_FAILURES
    elif verification_result.is_warned:
        return ExitCode.CHECK_WARNINGS
    else:
        return ExitCode.OK


def handle_publish_contract(
    contract_file_path: Optional[str],
    soda_cloud_file_path: Optional[str],
) -> ExitCode:
    try:
        contract_publication_result = publish_contract(contract_file_path, soda_cloud_file_path)
        if contract_publication_result.has_errors:
            # TODO: detect/deal with exit code 4?
            return ExitCode.LOG_ERRORS
        else:
            return ExitCode.OK
    except YamlParserException as exc:
        # The contract or the Soda Cloud file, so the message names neither.
        soda_logger.error(f"Failed to publish contract: {exc}")
        return ExitCode.LOG_ERRORS
    except Exception as exc:
        soda_logger.exception(f"Failed to publish contract: {exc}")
        return ExitCode.LOG_ERRORS


def handle_test_contract(
    contract_file_path: Optional[str],
    variables: Optional[Dict[str, str]],
) -> ExitCode:
    try:
        contract_verification_result = test_contract(contract_file_path=contract_file_path, variables=variables)
    except YamlParserException as exc:
        soda_logger.error(f"Failed to parse contract: {exc}")
        return ExitCode.LOG_ERRORS
    if contract_verification_result.has_errors:
        return ExitCode.LOG_ERRORS
    else:
        soda_logger.info(f"{Emoticons.WHITE_CHECK_MARK} {contract_file_path} is valid")
        return ExitCode.OK


def handle_fetch_contract(
    contract_file_paths: Optional[list[str]],
    dataset_identifiers: Optional[list[str]],
    soda_cloud_file_path: Optional[str],
) -> ExitCode:
    from soda_core.common.soda_cloud import SodaCloud

    soda_cloud_client: Optional[SodaCloud] = None
    try:
        if soda_cloud_file_path:
            soda_cloud_client = SodaCloud.from_config(soda_cloud_file_path)

        validate_fetch_arguments(contract_file_paths, dataset_identifiers, soda_cloud_client)

        # Fetch each contract paired with its file path, so a failed fetch
        # cannot shift a later contract into an earlier contract's file.
        fetched_contracts = []
        has_errors = False
        for contract_file_path, dataset_identifier in zip(contract_file_paths, dataset_identifiers):
            try:
                contract = soda_cloud_client.fetch_contract_for_dataset(dataset_identifier)
            except SodaCloudException as exc:
                soda_logger.error(f"Could not fetch contract for dataset '{dataset_identifier}': {exc}")
                has_errors = True
                continue
            if not contract:
                soda_logger.error(f"Could not fetch contract for dataset '{dataset_identifier}': skipping fetch")
                has_errors = True
                continue
            fetched_contracts.append((contract_file_path, ContractYamlSource.from_str(contract)))

        # write to local contract YAML files
        for contract_file_path, contract_yaml in fetched_contracts:
            dir_name = dirname(contract_file_path)
            try:
                Path(dir_name).mkdir(parents=True, exist_ok=True)
                if exists(contract_file_path):
                    action = "Updated"
                else:
                    action = "Created"
                with open(contract_file_path, "w", encoding="utf-8") as contract_file:
                    contract_file.write(contract_yaml.yaml_str)
                soda_logger.info(f"{Emoticons.WHITE_CHECK_MARK}  {action} contract source file '{contract_file_path}'")
            except Exception as exc:
                soda_logger.error(f"Could not write contract source file '{contract_file_path}': {exc}")
                has_errors = True

        return ExitCode.LOG_ERRORS if has_errors else ExitCode.OK

    except (InvalidArgumentException, Exception) as exc:
        soda_logger.exception(f"Unexpected error during contract fetching: {exc}")
        return ExitCode.LOG_ERRORS


def validate_fetch_arguments(
    contract_file_paths: Optional[list[str]],
    dataset_identifiers: Optional[list[str]],
    soda_cloud_file_path: Optional[str],
) -> None:
    if not contract_file_paths:
        raise InvalidArgumentException(
            "A Soda Data Contract file path is required to use the fetch command. "
            "Please provide the '-f/--file' argument with a valid contract file path."
        )
    if not dataset_identifiers:
        raise InvalidArgumentException(
            "A Soda Cloud dataset identifier is required to use the fetch command. "
            "Please provide the '-d/--dataset' argument with a valid dataset identifier."
        )
    if not soda_cloud_file_path:
        raise InvalidArgumentException(
            "A Soda Cloud configuration file is required to use the fetch command. "
            "Please provide the '--soda-cloud' argument with a valid configuration file path."
        )
    if len(contract_file_paths) != len(dataset_identifiers):
        raise InvalidArgumentException(
            "The number of contract file paths must match the number of dataset identifiers. "
            "Ensure that each contract corresponds to a specific dataset."
        )
