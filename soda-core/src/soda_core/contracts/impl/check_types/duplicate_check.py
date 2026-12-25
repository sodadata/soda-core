from __future__ import annotations

import logging

from soda_core.common.data_source_impl import DataSourceImpl
from soda_core.common.logging_constants import soda_logger
from soda_core.common.sql_dialect import *
from soda_core.contracts.contract_verification import CheckResult
from soda_core.contracts.impl.check_types.duplicate_check_yaml import (
    ColumnDuplicateCheckYaml,
    MultiColumnDuplicateCheckYaml,
)
from soda_core.contracts.impl.check_types.invalidity_check_yaml import InvalidCheckYaml
from soda_core.contracts.impl.check_types.missing_check import MissingCountMetricImpl
from soda_core.contracts.impl.check_types.row_count_check import RowCountMetricImpl
from soda_core.contracts.impl.contract_verification_impl import (
    AggregationMetricImpl,
    CheckImpl,
    CheckParser,
    ColumnImpl,
    ContractImpl,
    DerivedMetricImpl,
    MeasurementValues,
    MetricImpl,
    MissingAndValidity,
    MissingAndValidityCheckImpl,
    ThresholdImpl,
    ThresholdType,
)

logger: logging.Logger = soda_logger


class DuplicateCheckParser(CheckParser):
    def get_check_type_names(self) -> list[str]:
        return ["duplicate"]

    def parse_check(
        self,
        contract_impl: ContractImpl,
        column_impl: Optional[ColumnImpl],
        check_yaml: InvalidCheckYaml,
    ) -> Optional[CheckImpl]:
        if column_impl:
            return ColumnDuplicateCheckImpl(
                contract_impl=contract_impl,
                column_impl=column_impl,
                check_yaml=check_yaml,
            )
        else:
            return MultiColumnDuplicateCheckImpl(
                contract_impl=contract_impl,
                check_yaml=check_yaml,
            )


class ColumnDuplicateCheckImpl(MissingAndValidityCheckImpl):
    def __init__(
        self,
        contract_impl: ContractImpl,
        column_impl: ColumnImpl,
        check_yaml: ColumnDuplicateCheckYaml,
    ):
        super().__init__(
            contract_impl=contract_impl,
            column_impl=column_impl,
            check_yaml=check_yaml,
        )
        self.threshold = ThresholdImpl.create(
            threshold_yaml=check_yaml.threshold,
            default_threshold=ThresholdImpl(type=ThresholdType.SINGLE_COMPARATOR, must_be=0),
        )
        self.metric_name = "duplicate_percent" if check_yaml.metric == "percent" else "duplicate_count"

    def setup_metrics(
        self,
        contract_impl: ContractImpl,
        column_impl: ColumnImpl,
        check_yaml: ColumnDuplicateCheckYaml,
    ):
        self.distinct_count_metric_impl: MetricImpl = self._resolve_metric(
            ColumnDistinctCountMetricImpl(contract_impl=contract_impl, column_impl=column_impl, check_impl=self)
        )

        self.check_rows_tested_metric_impl = self._resolve_metric(
            RowCountMetricImpl(
                contract_impl=contract_impl,
                check_impl=self,
            )
        )

        self.missing_count_metric_impl = self._resolve_metric(
            MissingCountMetricImpl(contract_impl=contract_impl, column_impl=column_impl, check_impl=self)
        )

        self.duplicate_count_metric_impl = self._resolve_metric(
            DuplicateCountMetricImpl(
                metric_type="duplicate_count",
                distinct_count_metric_impl=self.distinct_count_metric_impl,
                valid_count_metric_impl=self.check_rows_tested_metric_impl,
                missing_count_metric_impl=self.missing_count_metric_impl,
                check_filter=self.check_yaml.filter,
                missing_and_validity=self.missing_and_validity,
            )
        )

        self.duplicate_percent_metric_impl = self._resolve_metric(
            DuplicatePercentMetricImpl(
                duplicate_count_metric_impl=self.duplicate_count_metric_impl,
                rows_tested_metric_impl=self.check_rows_tested_metric_impl,
                missing_count_metric_impl=self.missing_count_metric_impl,
            )
        )

    def get_required_metric_impls(self) -> list[MetricImpl]:
        return [
            self.check_rows_tested_metric_impl,
            self.missing_count_metric_impl,
            self.distinct_count_metric_impl,
        ]

    def evaluate(self, measurement_values: MeasurementValues) -> CheckResult:
        distinct_count = measurement_values.get_value(self.distinct_count_metric_impl)
        check_rows_tested_count = measurement_values.get_value(self.check_rows_tested_metric_impl)
        missing_count = measurement_values.get_value(self.missing_count_metric_impl)

        duplicate_count: int = check_rows_tested_count - missing_count - distinct_count
        duplicate_percent: float = 0
        non_missing_total: int = check_rows_tested_count - missing_count
        if non_missing_total > 0:
            duplicate_percent = duplicate_count * 100 / non_missing_total

        threshold_value: Number = duplicate_percent if self.metric_name == "duplicate_percent" else duplicate_count
        outcome = self.evaluate_threshold(threshold_value)

        diagnostic_metric_values: dict[str, float] = {
            "duplicate_count": duplicate_count,
            "duplicate_percent": duplicate_percent,
            "check_rows_tested": check_rows_tested_count,
            "missing_count": missing_count,
            "dataset_rows_tested": self.contract_impl.dataset_rows_tested,
        }

        return CheckResult(
            check=self._build_check_info(),
            outcome=outcome,
            threshold_value=threshold_value,
            diagnostic_metric_values=diagnostic_metric_values,
        )


class ColumnDistinctCountMetricImpl(AggregationMetricImpl):
    def __init__(
        self,
        contract_impl: ContractImpl,
        column_impl: ColumnImpl,
        check_impl: MissingAndValidityCheckImpl,
    ):
        super().__init__(
            check_impl=check_impl,
            contract_impl=contract_impl,
            column_impl=column_impl,
            metric_type="distinct_count",
            check_filter=check_impl.check_yaml.filter,
            missing_and_validity=check_impl.missing_and_validity,
            column_expression=check_impl.column_expression,
        )

    def sql_expression(self) -> SqlExpression:
        column_expression: COLUMN | SqlExpressionStr = self.column_expression
        filters: list[SqlExpression] = [SqlExpressionStr.optional(self.check_filter)]
        if self.missing_and_validity:
            filters.append(
                NOT(
                    OR.optional(
                        [
                            self.missing_and_validity.is_missing_expr(column_expression),
                        ]
                    )
                )
            )
        filter_expr: Optional[SqlExpression] = AND.optional(filters)
        if filter_expr:
            return COUNT(DISTINCT(CASE_WHEN(filter_expr, column_expression)))
        else:
            return COUNT(DISTINCT(column_expression))

    def convert_db_value(self, value) -> int:
        # Note: expression SUM(CASE WHEN "id" IS NULL THEN 1 ELSE 0 END) gives NULL / None as a result if
        # there are no rows
        return int(value) if value is not None else 0


class DuplicateCountMetricImpl(DerivedMetricImpl):
    def __init__(
        self,
        metric_type: str,
        distinct_count_metric_impl: MetricImpl,
        valid_count_metric_impl: MetricImpl,
        missing_count_metric_impl: MetricImpl,
        check_filter: Optional[str],
        missing_and_validity: Optional[MissingAndValidity],
    ):
        self.distinct_count_metric_impl: MetricImpl = distinct_count_metric_impl
        self.valid_count_metric_impl: MetricImpl = valid_count_metric_impl
        self.missing_count_metric_impl: MetricImpl = missing_count_metric_impl
        # Mind the ordering as the self._build_id() must come last
        super().__init__(
            contract_impl=distinct_count_metric_impl.contract_impl,
            column_impl=distinct_count_metric_impl.column_impl,
            metric_type=metric_type,
            check_filter=check_filter,
            missing_and_validity=missing_and_validity,
            scope=distinct_count_metric_impl.scope,
        )

    def get_metric_dependencies(self) -> list[MetricImpl]:
        return [self.distinct_count_metric_impl, self.valid_count_metric_impl, self.missing_count_metric_impl]

    def compute_derived_value(self, measurement_values: MeasurementValues) -> Optional[Number]:
        values = self.gather_dependency_values(measurement_values)
        if values is None:
            return None
        distinct_count, valid_count, missing_count = values
        return valid_count - missing_count - distinct_count


class DuplicatePercentMetricImpl(DerivedMetricImpl):
    """Duplicate percent over non-missing rows, matching the check evaluation."""

    def __init__(
        self,
        duplicate_count_metric_impl: MetricImpl,
        rows_tested_metric_impl: MetricImpl,
        missing_count_metric_impl: MetricImpl,
    ):
        self.duplicate_count_metric_impl: MetricImpl = duplicate_count_metric_impl
        self.rows_tested_metric_impl: MetricImpl = rows_tested_metric_impl
        self.missing_count_metric_impl: MetricImpl = missing_count_metric_impl
        # Mind the ordering as the self._build_id() must come last
        super().__init__(
            contract_impl=duplicate_count_metric_impl.contract_impl,
            column_impl=duplicate_count_metric_impl.column_impl,
            metric_type="duplicate_percent",
            check_filter=None,
            scope=duplicate_count_metric_impl.scope,
        )

    def get_metric_dependencies(self) -> list[MetricImpl]:
        return [self.duplicate_count_metric_impl, self.rows_tested_metric_impl, self.missing_count_metric_impl]

    def compute_derived_value(self, measurement_values: MeasurementValues) -> Optional[Number]:
        values = self.gather_dependency_values(measurement_values)
        if values is None:
            return None
        duplicate_count, rows_tested, missing_count = values
        non_missing_total = rows_tested - missing_count
        return (duplicate_count * 100 / non_missing_total) if non_missing_total > 0 else 0


class MultiColumnDuplicateCheckImpl(CheckImpl):
    def __init__(
        self,
        contract_impl: ContractImpl,
        check_yaml: MultiColumnDuplicateCheckYaml,
    ):
        super().__init__(
            contract_impl=contract_impl,
            column_impl=None,
            check_yaml=check_yaml,
        )
        self.threshold = ThresholdImpl.create(
            threshold_yaml=check_yaml.threshold,
            default_threshold=ThresholdImpl(type=ThresholdType.SINGLE_COMPARATOR, must_be=0),
        )

    def setup_metrics(
        self,
        contract_impl: ContractImpl,
        column_impl: Optional[ColumnImpl],
        check_yaml: MultiColumnDuplicateCheckYaml,
    ):
        self.metric_name = "duplicate_percent" if check_yaml.metric == "percent" else "duplicate_count"

        self.multi_column_distinct_count_metric_impl: MetricImpl = self._resolve_metric(
            MultiColumnDistinctCountMetricImpl(
                contract_impl=contract_impl,
                check_impl=self,
                column_expressions=[COLUMN(column) for column in check_yaml.columns],
            )
        )

        self.row_count_metric_impl = self._resolve_metric(
            RowCountMetricImpl(
                contract_impl=contract_impl,
                check_impl=self,
            )
        )

        # self.duplicate_count_metric_impl = self._resolve_metric(
        #     MultiColumnDuplicateCountMetricImpl(
        #         metric_type="duplicate_count",
        #         multi_column_distinct_count_metric_impl=self.multi_column_distinct_count_metric_impl,
        #         row_count_metric_impl=self.row_count_metric_impl,
        #         check_filter=self.check_yaml.filter,
        #     )
        # )
        #
        # self.duplicate_percent_metric_impl = self._resolve_metric(
        #     DerivedPercentageMetricImpl(
        #         metric_type="duplicate_percent",
        #         fraction_metric_impl=self.duplicate_count_metric_impl,
        #         total_metric_impl=self.row_count_metric_impl,
        #     )
        # )

    def get_required_metric_impls(self) -> list[MetricImpl]:
        return [self.row_count_metric_impl, self.multi_column_distinct_count_metric_impl]

    def unsupported_reason(self, data_source_impl: Optional[DataSourceImpl]) -> Optional[str]:
        # Without the hash the distinct count is unmeasured, which convert_db_value coerces to 0 —
        # making duplicate_count equal row_count and reporting every row as a duplicate.
        if data_source_impl is not None and not data_source_impl.supports_row_hashing:
            # "dataset-level", not "multi-column": the hash is emitted even for `columns: [one]`.
            return (
                f"a dataset-level duplicate check identifies rows by a row hash, which data source "
                f"'{data_source_impl.name}' cannot express in its query language. Declaring the check "
                f"under a single column instead avoids the hash, but excludes missing values"
            )
        return None

    def evaluate(self, measurement_values: MeasurementValues) -> CheckResult:
        row_count: int = measurement_values.get_value(self.row_count_metric_impl)
        distinct_count: int = measurement_values.get_value(self.multi_column_distinct_count_metric_impl)

        duplicate_count: int = row_count - distinct_count
        duplicate_percent: float = duplicate_count * 100 / row_count if row_count > 0 else 0

        threshold_value: Number = duplicate_percent if self.metric_name == "duplicate_percent" else duplicate_count
        outcome = self.evaluate_threshold(threshold_value)

        diagnostic_metric_values: dict[str, float] = {
            "duplicate_count": duplicate_count,
            "duplicate_percent": duplicate_percent,
            "check_rows_tested": row_count,
            "dataset_rows_tested": self.contract_impl.dataset_rows_tested,
        }

        return CheckResult(
            check=self._build_check_info(),
            outcome=outcome,
            threshold_value=threshold_value,
            diagnostic_metric_values=diagnostic_metric_values,
        )


class MultiColumnDistinctCountMetricImpl(AggregationMetricImpl):
    def __init__(
        self,
        contract_impl: ContractImpl,
        check_impl: MultiColumnDuplicateCheckImpl,
        column_expressions: list[COLUMN | SqlExpressionStr],
        data_source_impl: Optional[DataSourceImpl] = None,
        dataset_identifier: Optional[DatasetIdentifier] = None,
        scoped: bool = True,
    ):
        self.column_expressions: list[COLUMN | SqlExpressionStr] = column_expressions
        super().__init__(
            check_impl=check_impl,
            scoped=scoped,
            contract_impl=contract_impl,
            metric_type="distinct_count",
            check_filter=check_impl.check_yaml.filter,
            data_source_impl=data_source_impl,
            dataset_identifier=dataset_identifier,
        )

    def _get_id_properties(self) -> dict[str, any]:
        id_properties: dict[str, str] = super()._get_id_properties()
        if isinstance(self.column_expressions, list):
            for index, column_expression in enumerate(self.column_expressions):
                id_properties[f"column[{index}]"] = str(column_expression)
        return id_properties

    def sql_expression(self) -> SqlExpression:
        filter_expr: SqlExpression = SqlExpressionStr.optional(self.check_filter)
        # "database-equality" so a multi-column duplicate check agrees with the single-column one
        # above, which uses COUNT(DISTINCT(column)) and therefore folds under the data source's
        # own text comparison. Without it the two answered differently about the same data on a
        # case-insensitive collation, and the failed-rows query — which hashes the same way —
        # could not return the rows this count reported. Identity on byte-exact dialects, so
        # their SQL is unchanged.
        combined_hash = COMBINED_HASH(self.column_expressions, comparison_mode="database-equality")
        if filter_expr:
            return COUNT(DISTINCT(CASE_WHEN(filter_expr, combined_hash)))
        else:
            return COUNT(DISTINCT(combined_hash))

    def convert_db_value(self, value) -> int:
        # Note: expression SUM(CASE WHEN "id" IS NULL THEN 1 ELSE 0 END) gives NULL / None as a result if
        # there are no rows
        return int(value) if value is not None else 0


class MultiColumnDuplicateCountMetricImpl(DerivedMetricImpl):
    def __init__(
        self,
        metric_type: str,
        multi_column_distinct_count_metric_impl: MetricImpl,
        row_count_metric_impl: MetricImpl,
        check_filter: Optional[str],
    ):
        self.multi_column_distinct_count_metric_impl: MetricImpl = multi_column_distinct_count_metric_impl
        self.row_count_metric_impl: MetricImpl = row_count_metric_impl
        # Mind the ordering as the self._build_id() must come last
        super().__init__(
            contract_impl=multi_column_distinct_count_metric_impl.contract_impl,
            column_impl=multi_column_distinct_count_metric_impl.column_impl,
            metric_type=metric_type,
            check_filter=check_filter,
            scope=multi_column_distinct_count_metric_impl.scope,
        )

    def get_metric_dependencies(self) -> list[MetricImpl]:
        return [self.multi_column_distinct_count_metric_impl, self.row_count_metric_impl]

    def compute_derived_value(self, measurement_values: MeasurementValues) -> Optional[Number]:
        values = self.gather_dependency_values(measurement_values)
        if values is None:
            return None
        distinct_count, row_count = values
        return row_count - distinct_count
