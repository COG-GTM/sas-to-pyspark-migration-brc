import yaml
import pytest

from parity.config import ParityConfig


def test_from_yaml_round_trip(tmp_path):
    path = tmp_path / "config.yaml"
    path.write_text(
        yaml.safe_dump(
            {
                "key_columns": ["id"],
                "legacy": {"path": "legacy.csv", "format": "csv"},
                "new": {"path": "new.csv", "format": "csv"},
                "tolerance": {"absolute": 0.1},
                "column_tolerances": {"score": {"relative": 0.05}},
            }
        ),
        encoding="utf-8",
    )
    config = ParityConfig.from_yaml(str(path))
    assert config.key_columns == ["id"]
    assert config.legacy.options["header"] == "true"
    assert config.tolerance.absolute == 0.1
    assert config.column_tolerances["score"].relative == 0.05


def test_missing_key_columns_raises():
    with pytest.raises(ValueError, match="key_columns"):
        ParityConfig.from_dict(
            {"legacy": {"path": "a"}, "new": {"path": "b"}}
        )
