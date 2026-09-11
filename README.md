# sas-to-pyspark-migration-brc

## Overview

This project supports a staged migration from SAS to PySpark:

1. Parsing SAS source
2. Translating SAS logic
3. Aligning types and execution semantics
4. Testing data parity between legacy and migrated outputs

The repository currently implements the **Data Parity Testing** stage. It compares
CSV or Parquet datasets by key, with schema checks, null-safe values, and numeric
tolerances.

## Installation

Create or activate a Python environment, then install the runtime and test
dependencies:

```bash
pip install -r requirements.txt
```

Java and a compatible PySpark installation are also required.

## Running parity checks

Run the included example using the module entry point:

```bash
PYTHONPATH=src python3 -m parity.runner --config configs/parity_example.yaml
```

Use `--output-dir` to override the configured report directory, or
`--app-name` and `--master` to configure Spark.

## Config format

Configuration is YAML. Dataset options are passed to `spark.read.options`;
CSV datasets default to `header=true` and `inferSchema=true`.

```yaml
key_columns: [id]
legacy:
  path: examples/data/legacy.csv
  format: csv
  options: {}
new:
  path: examples/data/new.csv
  format: csv
  options: {}
ignore_columns: [load_timestamp]
tolerance:
  absolute: 0.01
  relative: 0.001
column_tolerances:
  amount:
    absolute: 0.1
output_dir: parity_reports
```

`format` is either `csv` or `parquet`; `key_columns` must be non-empty.

## Interpreting the report

Each run writes a human-readable summary and a machine-readable JSON report.
The report includes schema issues, legacy and new row counts, keys missing from
either dataset, mismatched row and column counts, compared columns, and sample
values for mismatches. Exit codes are:

- `0`: parity passed
- `1`: parity comparison completed but failed
- `2`: configuration, input, or execution error

## Running tests

```bash
python3 -m pytest -q
```

## Project layout

```text
src/parity/       parity configuration, comparison, reporting, and CLI
tests/            Spark-backed unit and end-to-end tests
configs/          example parity configuration
examples/data/    tiny CSV inputs for the example run
```