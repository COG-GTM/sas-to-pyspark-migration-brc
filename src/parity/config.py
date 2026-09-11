"""Configuration models for parity runs."""

from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml


@dataclass
class DatasetConfig:
    path: str
    format: str = "parquet"
    options: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_dict(cls, value: Any) -> "DatasetConfig":
        if not isinstance(value, dict) or not value.get("path"):
            raise ValueError("dataset configuration requires a non-empty path")
        dataset_format = str(value.get("format", "parquet")).lower()
        if dataset_format not in {"csv", "parquet"}:
            raise ValueError(f"dataset format must be 'csv' or 'parquet', got {dataset_format!r}")
        options = {str(key): str(option) for key, option in (value.get("options") or {}).items()}
        if dataset_format == "csv":
            options.setdefault("header", "true")
            options.setdefault("inferSchema", "true")
        return cls(path=str(value["path"]), format=dataset_format, options=options)


@dataclass
class ToleranceConfig:
    absolute: float = 0.0
    relative: float = 0.0

    @classmethod
    def from_dict(cls, value: Any) -> "ToleranceConfig":
        value = value or {}
        return cls(absolute=float(value.get("absolute", 0.0)), relative=float(value.get("relative", 0.0)))


@dataclass
class ParityConfig:
    key_columns: list[str]
    legacy: DatasetConfig
    new: DatasetConfig
    ignore_columns: list[str] = field(default_factory=list)
    tolerance: ToleranceConfig = field(default_factory=ToleranceConfig)
    column_tolerances: dict[str, ToleranceConfig] = field(default_factory=dict)
    output_dir: str = "parity_reports"

    def __post_init__(self) -> None:
        if not self.key_columns:
            raise ValueError("key_columns must contain at least one column")
        for dataset in (self.legacy, self.new):
            if dataset.format not in {"csv", "parquet"}:
                raise ValueError(f"dataset format must be 'csv' or 'parquet', got {dataset.format!r}")

    @classmethod
    def from_dict(cls, value: dict[str, Any]) -> "ParityConfig":
        if not value.get("key_columns"):
            raise ValueError("key_columns must contain at least one column")
        return cls(
            key_columns=[str(column) for column in value["key_columns"]],
            legacy=DatasetConfig.from_dict(value.get("legacy")),
            new=DatasetConfig.from_dict(value.get("new")),
            ignore_columns=[str(column) for column in value.get("ignore_columns", [])],
            tolerance=ToleranceConfig.from_dict(value.get("tolerance")),
            column_tolerances={
                str(column): ToleranceConfig.from_dict(tolerance)
                for column, tolerance in (value.get("column_tolerances") or {}).items()
            },
            output_dir=str(value.get("output_dir", "parity_reports")),
        )

    @classmethod
    def from_yaml(cls, path: str) -> "ParityConfig":
        with Path(path).open(encoding="utf-8") as stream:
            data = yaml.safe_load(stream) or {}
        if not isinstance(data, dict):
            raise ValueError("parity configuration YAML must contain a mapping")
        return cls.from_dict(data)
