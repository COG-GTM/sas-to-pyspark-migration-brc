"""Command-line runner for DataFrame parity checks."""

import argparse
import logging
import sys

from pyspark.sql import DataFrame, SparkSession

from .config import DatasetConfig, ParityConfig
from .comparator import compare_dataframes
from .reporter import write_reports

LOGGER = logging.getLogger(__name__)


def load_dataset(spark: SparkSession, config: DatasetConfig) -> DataFrame:
    reader = spark.read.options(**config.options)
    return reader.format(config.format).load(config.path)


def build_spark(app_name: str, master: str) -> SparkSession:
    return SparkSession.builder.appName(app_name).master(master).getOrCreate()


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Compare legacy and PySpark datasets.")
    parser.add_argument("--config", required=True, help="Path to parity YAML configuration.")
    parser.add_argument("--output-dir", help="Override the output_dir from the configuration.")
    parser.add_argument("--app-name", default="sas-pyspark-parity")
    parser.add_argument("--master", default="local[*]")
    args = parser.parse_args(argv)
    spark = None
    try:
        config = ParityConfig.from_yaml(args.config)
        spark = build_spark(args.app_name, args.master)
        legacy = load_dataset(spark, config.legacy)
        new = load_dataset(spark, config.new)
        result = compare_dataframes(legacy, new, config)
        write_reports(result, args.output_dir or config.output_dir)
        return 0 if result.passed else 1
    except Exception:
        LOGGER.exception("Parity run failed")
        return 2
    finally:
        if spark is not None:
            spark.stop()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    sys.exit(main())
