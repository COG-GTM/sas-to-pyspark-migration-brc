"""Spark DataFrame comparison primitives."""

from dataclasses import asdict, dataclass
from decimal import Decimal
from typing import Any

from pyspark.sql import DataFrame, functions as F
from pyspark.sql.types import (
    ByteType,
    DecimalType,
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    ShortType,
)

from .config import ParityConfig, ToleranceConfig


@dataclass
class ColumnDiff:
    column: str
    mismatch_count: int
    legacy_type: str | None
    new_type: str | None
    sample_mismatches: list[dict]


@dataclass
class ParityResult:
    schema_match: bool
    schema_issues: list[str]
    legacy_row_count: int
    new_row_count: int
    row_count_match: bool
    missing_in_new: int
    extra_in_new: int
    mismatched_rows: int
    column_diffs: list[ColumnDiff]
    compared_columns: list[str]

    @property
    def passed(self) -> bool:
        return (
            self.schema_match
            and self.row_count_match
            and self.missing_in_new == 0
            and self.extra_in_new == 0
            and self.mismatched_rows == 0
        )

    def to_dict(self) -> dict:
        return asdict(self) | {"passed": self.passed}


def compare_schemas(legacy: DataFrame, new: DataFrame, ignore_columns: list[str]) -> tuple[bool, list[str]]:
    ignored = set(ignore_columns)
    legacy_columns = set(legacy.columns) - ignored
    new_columns = set(new.columns) - ignored
    issues = [f"missing in new: {column}" for column in sorted(legacy_columns - new_columns)]
    issues.extend(f"extra in new: {column}" for column in sorted(new_columns - legacy_columns))
    legacy_types = {field.name: field.dataType.simpleString() for field in legacy.schema.fields}
    new_types = {field.name: field.dataType.simpleString() for field in new.schema.fields}
    issues.extend(
        f"type mismatch for {column}: legacy={legacy_types[column]}, new={new_types[column]}"
        for column in sorted(legacy_columns & new_columns)
        if legacy_types[column] != new_types[column]
    )
    return not issues, issues


def _is_numeric(data_type: Any) -> bool:
    return isinstance(data_type, (ByteType, ShortType, IntegerType, LongType, FloatType, DoubleType, DecimalType))


def _json_value(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Decimal):
        return str(value)
    return str(value)


def _mismatch_expression(left, right, legacy_type, new_type, tolerance: ToleranceConfig):
    if _is_numeric(legacy_type) and _is_numeric(new_type):
        both_null = left.isNull() & right.isNull()
        one_null = (left.isNull() & right.isNotNull()) | (left.isNotNull() & right.isNull())
        difference = F.abs(left.cast("double") - right.cast("double"))
        limit = F.greatest(
            F.lit(float(tolerance.absolute)),
            F.lit(float(tolerance.relative)) * F.greatest(F.abs(left.cast("double")), F.abs(right.cast("double"))),
        )
        return (~both_null) & (one_null | (difference > limit))
    if legacy_type != new_type:
        left, right = left.cast("string"), right.cast("string")
    return ~left.eqNullSafe(right)


def compare_dataframes(legacy: DataFrame, new: DataFrame, config: ParityConfig) -> ParityResult:
    schema_match, schema_issues = compare_schemas(legacy, new, config.ignore_columns)
    legacy_count, new_count = legacy.count(), new.count()
    legacy_fields = {field.name: field for field in legacy.schema.fields}
    new_fields = {field.name: field for field in new.schema.fields}
    compared_columns = [
        column
        for column in legacy.columns
        if column in new_fields and column not in set(config.key_columns) | set(config.ignore_columns)
    ]
    legacy_aliases = [F.col(column).alias(f"legacy__{column}") for column in legacy.columns]
    new_aliases = [F.col(column).alias(f"new__{column}") for column in new.columns]
    joined = legacy.select(*legacy_aliases, F.lit(1).alias("_legacy_present")).join(
        new.select(*new_aliases, F.lit(1).alias("_new_present")),
        on=[
            F.col(f"legacy__{column}").eqNullSafe(F.col(f"new__{column}"))
            for column in config.key_columns
        ],
        how="full",
    )

    mismatch_columns = {}
    for column in compared_columns:
        tolerance = config.column_tolerances.get(column, config.tolerance)
        mismatch_columns[column] = _mismatch_expression(
            F.col(f"legacy__{column}"),
            F.col(f"new__{column}"),
            legacy_fields[column].dataType,
            new_fields[column].dataType,
            tolerance,
        )
    aggregation = [
        F.sum(F.when(F.col("_new_present").isNull() & F.col("_legacy_present").isNotNull(), 1).otherwise(0)).alias(
            "_missing"
        ),
        F.sum(F.when(F.col("_legacy_present").isNull() & F.col("_new_present").isNotNull(), 1).otherwise(0)).alias(
            "_extra"
        ),
    ]
    flags = []
    for column, expression in mismatch_columns.items():
        flag = F.when(
            F.col("_legacy_present").isNotNull() & F.col("_new_present").isNotNull() & expression, 1
        ).otherwise(0)
        flags.append(flag.alias(f"_flag_{column}"))
        aggregation.append(F.sum(flag).alias(f"_count_{column}"))
    if flags:
        any_flag = flags[0] if len(flags) == 1 else F.greatest(*flags)
        aggregation.append(F.sum(any_flag).alias("_mismatched_rows"))
    totals = joined.agg(*aggregation).first().asDict()

    column_diffs = []
    for column in compared_columns:
        mismatch_count = int(totals.get(f"_count_{column}") or 0)
        samples = []
        if mismatch_count:
            expression = mismatch_columns[column]
            rows = (
                joined.filter(
                    F.col("_legacy_present").isNotNull() & F.col("_new_present").isNotNull() & expression
                )
                .select(
                    *[F.col(f"legacy__{key}").alias(key) for key in config.key_columns],
                    F.col(f"legacy__{column}").alias("legacy_value"),
                    F.col(f"new__{column}").alias("new_value"),
                )
                .limit(5)
                .collect()
            )
            samples = [
                {**{key: _json_value(row[key]) for key in config.key_columns},
                 "legacy_value": _json_value(row["legacy_value"]),
                 "new_value": _json_value(row["new_value"])}
                for row in rows
            ]
        column_diffs.append(
            ColumnDiff(
                column=column,
                mismatch_count=mismatch_count,
                legacy_type=legacy_fields[column].dataType.simpleString(),
                new_type=new_fields[column].dataType.simpleString(),
                sample_mismatches=samples,
            )
        )
    return ParityResult(
        schema_match=schema_match,
        schema_issues=schema_issues,
        legacy_row_count=legacy_count,
        new_row_count=new_count,
        row_count_match=legacy_count == new_count,
        missing_in_new=int(totals.get("_missing") or 0),
        extra_in_new=int(totals.get("_extra") or 0),
        mismatched_rows=int(totals.get("_mismatched_rows") or 0),
        column_diffs=column_diffs,
        compared_columns=compared_columns,
    )
