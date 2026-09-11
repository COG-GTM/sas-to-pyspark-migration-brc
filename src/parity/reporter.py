"""Execution Logging & Observability hook for parity results.

The JSON artifact is the machine-readable output for downstream dashboards.
"""

import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from .comparator import ParityResult

LOGGER = logging.getLogger(__name__)


def format_summary(result: ParityResult) -> str:
    lines = [
        f"Parity result: {'PASS' if result.passed else 'FAIL'}",
        f"Schema match: {result.schema_match}",
        f"Rows: legacy={result.legacy_row_count}, new={result.new_row_count}, match={result.row_count_match}",
        f"Keys: missing_in_new={result.missing_in_new}, extra_in_new={result.extra_in_new}",
        f"Mismatched rows: {result.mismatched_rows}",
        f"Compared columns: {', '.join(result.compared_columns) or '(none)'}",
    ]
    if result.schema_issues:
        lines.append("Schema issues:")
        lines.extend(f"  - {issue}" for issue in result.schema_issues)
    lines.append("Column diffs:")
    lines.append("  column | mismatches | legacy type | new type")
    lines.extend(
        f"  {diff.column} | {diff.mismatch_count} | {diff.legacy_type} | {diff.new_type}"
        for diff in result.column_diffs
    )
    return "\n".join(lines)


def write_reports(result: ParityResult, output_dir: str, run_id: str | None = None) -> tuple[Path, Path]:
    run_id = run_id or datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    destination = Path(output_dir)
    destination.mkdir(parents=True, exist_ok=True)
    summary_path = destination / f"parity_summary_{run_id}.txt"
    report_path = destination / f"parity_report_{run_id}.json"
    summary = format_summary(result)
    summary_path.write_text(summary + "\n", encoding="utf-8")
    payload = {
        "run_id": run_id,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "passed": result.passed,
        **result.to_dict(),
    }
    report_path.write_text(json.dumps(payload, indent=2, default=str) + "\n", encoding="utf-8")
    LOGGER.info("%s", summary)
    return summary_path, report_path
