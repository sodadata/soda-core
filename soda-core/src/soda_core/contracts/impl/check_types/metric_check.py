from __future__ import annotations

import logging

from soda_core.common.data_source_impl import DataSourceImpl
from soda_core.common.data_source_results import QueryResult
from soda_core.common.logging_constants import soda_logger
from soda_core.common.sql_dialect import *
from soda_core.contracts.contract_verification import CheckOutcome, CheckResult, Measurement
from soda_core.contracts.impl.check_types.metric_check_yaml import MetricCheckYaml
from soda_core.contracts.impl.check_types.row_count_check import RowCountMetricImpl
from soda_core.contracts.impl.contract_verification_impl import (
    AggregationMetricImpl,
    CheckImpl,
    CheckParser,
    ColumnImpl,
    ContractImpl,
    MeasurementValues,
    MetricImpl,
    Query,
    ThresholdImpl,
)

logger: logging.Logger = soda_logger


class MetricCheckParser(CheckParser):
    def get_check_type_names(self) -> list[str]:
        return ["metric"]

    def parse_check(
        self,
        contract_impl: ContractImpl,
        column_impl: Optional[ColumnImpl],
        check_yaml: MetricCheckYaml,
    ) -> Optional[CheckImpl]:
        return MetricCheckImpl(
            contract_impl=contract_impl,
            column_impl=column_impl,
            check_yaml=check_yaml,
        )


class MetricCheckImpl(CheckImpl):
    def __init__(
        self,
        contract_impl: ContractImpl,
        column_impl: ColumnImpl,
        check_yaml: MetricCheckYaml,
    ):
        super().__init__(
            contract_impl=contract_impl,
            column_impl=column_impl,
            check_yaml=check_yaml,
        )
        self.metric_check_yaml: MetricCheckYaml = check_yaml
        self.threshold = ThresholdImpl.create(
            threshold_yaml=check_yaml.threshold,
        )

    def setup_metrics(
        self,
        contract_impl: ContractImpl,
        column_impl: ColumnImpl,
        check_yaml: MetricCheckYaml,
    ):
        self.numeric_metric_impl: Optional[MetricImpl] = None
        if self.metric_check_yaml.expression:
            self.numeric_metric_impl = self._resolve_metric(
                MetricExpressionMetricImpl(contract_impl=contract_impl, column_impl=column_impl, check_impl=self)
            )
            self.check_rows_tested_metric_impl: MetricImpl = self._resolve_metric(
                RowCountMetricImpl(contract_impl=contract_impl, check_impl=self)
            )

        elif self.metric_check_yaml.query:
            sql = self.metric_check_yaml.query

            if contract_impl.should_apply_sampling:
                sql = contract_impl.data_source_impl.sql_dialect.apply_sampling(
                    sql, contract_impl.sampler_limit, sampler_type=contract_impl.sampler_type
                )

            self.numeric_metric_impl = self._resolve_metric(
                MetricQueryMetricImpl(contract_impl=contract_impl, column_impl=column_impl, check_impl=self)
            )
            if contract_impl.data_source_impl:
                metric_query: Query = MetricQuery(
                    data_source_impl=contract_impl.data_source_impl,
                    metrics=[self.numeric_metric_impl],
                    sql=sql,
                )
                self.queries.append(metric_query)

    def evaluate(self, measurement_values: MeasurementValues) -> CheckResult:
        outcome: CheckOutcome = CheckOutcome.NOT_EVALUATED

        numeric_metric_value: Optional[Number] = measurement_values.get_value(self.numeric_metric_impl)

        diagnostic_metric_values: dict[str, float] = {}

        diagnostic_metric_values: dict[str, float] = {
            "dataset_rows_tested": self.contract_impl.dataset_rows_tested,
        }

        outcome = self.evaluate_threshold(numeric_metric_value)

        return CheckResult(
            check=self._build_check_info(),
            outcome=outcome,
            threshold_value=numeric_metric_value,
            diagnostic_metric_values=diagnostic_metric_values,
        )


class MetricExpressionMetricImpl(AggregationMetricImpl):
    def __init__(
        self,
        contract_impl: ContractImpl,
        column_impl: ColumnImpl,
        check_impl: MetricCheckImpl,
        expression: str | None = None,
        data_source_impl: Optional[DataSourceImpl] = None,
        dataset_identifier: Optional[DatasetIdentifier] = None,
        scoped: bool = True,
    ):
        self.expression: str = expression or check_impl.check_yaml.expression
        super().__init__(
            check_impl=check_impl,
            scoped=scoped,
            contract_impl=contract_impl,
            column_impl=column_impl,
            metric_type=check_impl.type,
            check_filter=check_impl.check_yaml.filter,
            data_source_impl=data_source_impl,
            dataset_identifier=dataset_identifier,
        )

    def _get_id_properties(self) -> dict[str, any]:
        id_properties: dict[str, any] = super()._get_id_properties()
        id_properties["expression"] = self.expression
        return id_properties

    def sql_expression(self) -> SqlExpression:
        return SqlExpressionStr(self.expression)

    @property
    def query_where_filter(self) -> Optional[str]:
        # The expression is arbitrary user SQL, so the check filter cannot be folded
        # into it safely. The aggregation query applies it in WHERE instead (#3078).
        return self.check_filter

    def convert_db_value(self, value) -> Optional[float]:
        number: Optional[Number] = self._convert_db_value_to_number(
            value,
            source="Metric expression",
            hint=f"Make the expression return a number: {self.expression}",
        )
        return float(number) if number is not None else None


class MetricQueryMetricImpl(MetricImpl):
    def __init__(
        self,
        contract_impl: ContractImpl,
        column_impl: ColumnImpl,
        check_impl: MetricCheckImpl,
        query: Optional[str] = None,
        data_source_impl: Optional[DataSourceImpl] = None,
        dataset_identifier: Optional[DatasetIdentifier] = None,
        scoped: bool = True,
    ):
        self.query: str = query or check_impl.check_yaml.query
        super().__init__(
            check_impl=check_impl,
            scoped=scoped,
            contract_impl=contract_impl,
            column_impl=column_impl,
            metric_type=check_impl.type,
            check_filter=check_impl.check_yaml.filter,
            data_source_impl=data_source_impl,
            dataset_identifier=dataset_identifier,
        )

    def _get_id_properties(self) -> dict[str, any]:
        id_properties: dict[str, any] = super()._get_id_properties()
        id_properties["query"] = self.query
        return id_properties

    def convert_db_value(self, value: any) -> Optional[Number]:
        return self._convert_db_value_to_number(
            value,
            source="Metric query",
            hint=(
                "Make the query return a single numeric value in its first column, for example "
                f"without a CAST to a string type.\nMetric query:\n{self.query}"
            ),
        )


class MetricQuery(Query):
    def __init__(self, data_source_impl: Optional[DataSourceImpl], metrics: list[MetricImpl], sql: str):
        super().__init__(data_source_impl=data_source_impl, metrics=metrics, sql=sql)

    def build_sql(self) -> str:
        return super().build_sql()

    def execute(self) -> list[Measurement]:
        try:
            query_result: QueryResult = self.data_source_impl.execute_query(self.sql)
        except Exception as e:
            logger.error(msg=f"Could not execute metric query: \n{self.sql}:\n{e}", exc_info=True)
            return []

        metric_impl: MetricImpl = self.metrics[0]
        if not query_result.rows:
            logger.warning(f"Metric query returned no rows:\n{self.sql}")
            metric_value = None
        else:
            self._warn_if_not_scalar(query_result)
            metric_value = metric_impl.convert_db_value(query_result.rows[0][0])

        return [Measurement(metric_id=metric_impl.id, value=metric_value, metric_name=metric_impl.type)]

    def _warn_if_not_scalar(self, query_result: QueryResult) -> None:
        # Only the first cell of the first row is read. Extra rows and columns are dropped, so say so.
        row_count: int = len(query_result.rows)
        column_count: int = len(query_result.rows[0])
        offenses: list[str] = []
        if row_count > 1:
            offenses.append(f"{row_count} rows, expected 1")
        if column_count > 1:
            offenses.append(f"{column_count} columns, expected 1")
        if not offenses:
            return
        message: str = f"Metric query returned {' and '.join(offenses)}. Using the first column of the first row."
        if row_count > 1:
            message += " Which row comes first is nondeterministic without an ORDER BY."
        logger.warning(f"{message}\nMetric query:\n{self.sql}")
