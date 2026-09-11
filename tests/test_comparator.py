from pyspark.sql.types import DoubleType, IntegerType, StructField, StructType

from parity.comparator import compare_dataframes
from parity.config import DatasetConfig, ParityConfig, ToleranceConfig


def config(**kwargs):
    return ParityConfig(
        key_columns=["id"],
        legacy=DatasetConfig("legacy"),
        new=DatasetConfig("new"),
        **kwargs,
    )


def test_identical_datasets_pass(spark):
    rows = [(1, 2.0), (2, 3.0)]
    legacy = spark.createDataFrame(rows, ["id", "value"])
    result = compare_dataframes(legacy, spark.createDataFrame(rows, ["id", "value"]), config())
    assert result.passed
    assert result.mismatched_rows == 0


def test_row_count_mismatch_reports_missing(spark):
    legacy = spark.createDataFrame([(1, "a"), (2, "b")], ["id", "value"])
    new = spark.createDataFrame([(1, "a")], ["id", "value"])
    result = compare_dataframes(legacy, new, config())
    assert not result.passed
    assert result.missing_in_new == 1
    assert result.extra_in_new == 0


def test_schema_extra_column_and_type_mismatch(spark):
    legacy = spark.createDataFrame([(1, 2)], ["id", "value"])
    new = spark.createDataFrame([(1, "2", "extra")], ["id", "value", "other"])
    result = compare_dataframes(legacy, new, config())
    assert not result.schema_match
    assert any("extra in new: other" in issue for issue in result.schema_issues)
    assert any("type mismatch for value" in issue for issue in result.schema_issues)


def test_value_mismatch_has_sample(spark):
    legacy = spark.createDataFrame([(1, 2.0)], ["id", "value"])
    new = spark.createDataFrame([(1, 4.0)], ["id", "value"])
    result = compare_dataframes(legacy, new, config())
    diff = result.column_diffs[0]
    assert result.mismatched_rows == 1
    assert diff.column == "value"
    assert diff.mismatch_count == 1
    assert diff.sample_mismatches[0]["id"] == 1


def test_within_absolute_tolerance_passes(spark):
    legacy = spark.createDataFrame([(1, 2.0)], ["id", "value"])
    new = spark.createDataFrame([(1, 2.05)], ["id", "value"])
    result = compare_dataframes(
        legacy, new, config(tolerance=ToleranceConfig(absolute=0.1))
    )
    assert result.passed


def test_within_relative_tolerance_passes(spark):
    legacy = spark.createDataFrame([(1, 100.0)], ["id", "value"])
    new = spark.createDataFrame([(1, 101.0)], ["id", "value"])
    result = compare_dataframes(
        legacy, new, config(tolerance=ToleranceConfig(relative=0.02))
    )
    assert result.passed


def test_ignore_columns_excluded(spark):
    legacy = spark.createDataFrame([(1, "old")], ["id", "run_id"])
    new = spark.createDataFrame([(1, "new")], ["id", "run_id"])
    result = compare_dataframes(legacy, new, config(ignore_columns=["run_id"]))
    assert result.passed
    assert result.compared_columns == []


def test_null_safe_key_and_value_comparison(spark):
    schema = StructType(
        [StructField("id", IntegerType(), True), StructField("value", DoubleType(), True)]
    )
    legacy = spark.createDataFrame([(None, None)], schema)
    new = spark.createDataFrame([(None, None)], schema)
    result = compare_dataframes(legacy, new, config())
    assert result.passed
    assert result.missing_in_new == 0
    assert result.extra_in_new == 0
