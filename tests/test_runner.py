import yaml

from parity.runner import main


def write_case(tmp_path, new_value):
    legacy = tmp_path / "legacy.csv"
    new = tmp_path / "new.csv"
    legacy.write_text("id,value\n1,10.0\n", encoding="utf-8")
    new.write_text(f"id,value\n1,{new_value}\n", encoding="utf-8")
    config = tmp_path / "config.yaml"
    config.write_text(
        yaml.safe_dump(
            {
                "key_columns": ["id"],
                "legacy": {"path": str(legacy), "format": "csv"},
                "new": {"path": str(new), "format": "csv"},
                "output_dir": str(tmp_path / "reports"),
            }
        ),
        encoding="utf-8",
    )
    return config


def test_runner_equal_csv_returns_zero(tmp_path):
    assert main(["--config", str(write_case(tmp_path, "10.0")), "--master", "local[2]"]) == 0


def test_runner_different_csv_returns_one(tmp_path):
    assert main(["--config", str(write_case(tmp_path, "11.0")), "--master", "local[2]"]) == 1
