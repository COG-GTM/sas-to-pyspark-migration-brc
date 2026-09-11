import json

from parity.comparator import ParityResult
from parity.reporter import write_reports


def test_write_reports_writes_text_and_json(tmp_path):
    result = ParityResult(
        schema_match=True,
        schema_issues=[],
        legacy_row_count=1,
        new_row_count=1,
        row_count_match=True,
        missing_in_new=0,
        extra_in_new=0,
        mismatched_rows=0,
        column_diffs=[],
        compared_columns=[],
    )
    summary_path, report_path = write_reports(result, str(tmp_path), run_id="test")
    assert summary_path.exists()
    assert report_path.exists()
    assert json.loads(report_path.read_text(encoding="utf-8"))["passed"] is True
