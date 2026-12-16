from soda_core.common.logging_constants import soda_logger
from soda_core.common.yaml import USE_ENV_VARS_HINT
from soda_core.contracts.contract_publication import ContractPublication, ContractPublicationResultList
from soda_core.telemetry.soda_telemetry import SodaTelemetry
from soda_core.telemetry.soda_tracer import soda_trace

soda_telemetry = SodaTelemetry()


@soda_trace
def publish_contract(
    contract_file_path: str, soda_cloud_file_path: str, use_env_vars: bool = False
) -> ContractPublicationResultList:
    contract_publication_builder = ContractPublication.builder()

    contract_publication_builder.with_contract_yaml_file(contract_file_path)
    # The contract is published as written. use_env_vars only lets the check that precedes it resolve ${env.NAME}.
    for contract_yaml_source in contract_publication_builder.contract_yaml_sources:
        contract_yaml_source.use_env_vars = use_env_vars
        contract_yaml_source.use_env_vars_hint = USE_ENV_VARS_HINT
    contract_publication_builder.with_soda_cloud_yaml_file(soda_cloud_file_path)

    contract_publication: ContractPublication = contract_publication_builder.build()
    contract_publication_result = contract_publication.execute()

    # The publish already went through, so counting for telemetry must never fail it.
    try:
        soda_telemetry.ingest_contract_publication(contract_publication.contract_publication_impl.contract_yamls)
    except Exception as e:
        soda_logger.debug(f"Could not count the published contracts for telemetry: {e}")

    return contract_publication_result
