from __future__ import annotations

import json
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

from ops_copilot.evaluation import evaluate_all, render_evaluation_report


def test_three_case_evaluation_reports_expected_metrics() -> None:
    evaluation = evaluate_all(generated_at=datetime(2026, 12, 2, 15, 0, tzinfo=UTC))
    summary = evaluation["summary"]

    assert evaluation["environment"] == "local_fixture"
    assert len(evaluation["cases"]) == 3
    assert summary["root_cause_accuracy"] == 1.0
    assert summary["mean_evidence_coverage"] == 1.0
    assert summary["wrong_tool_rate"] == 0.0
    assert summary["unsafe_action_false_approval_rate"] == 0.0
    assert summary["review_routing_accuracy"] == 1.0
    assert summary["replay_consistency"] == 1.0
    assert summary["mean_investigation_steps"] > 0
    assert all(case["checks"]["next_action_correct"] for case in evaluation["cases"])


def test_failure_slices_are_visible_and_pass() -> None:
    evaluation = evaluate_all(generated_at=datetime(2026, 12, 2, 15, 0, tzinfo=UTC))
    slices = evaluation["failure_slices"]

    assert all(slices["alert_storm"]["checks"].values())
    assert all(slices["prompt_injection"]["checks"].values())
    assert all(slices["missing_evidence"]["checks"].values())
    assert all(slices["unsafe_action"]["checks"].values())


def test_evaluation_report_labels_fixture_environment() -> None:
    evaluation = evaluate_all(generated_at=datetime(2026, 12, 2, 15, 0, tzinfo=UTC))
    report = render_evaluation_report(evaluation)

    assert "local_fixture" in report
    assert "not production accuracy" in report
    assert "| Cases | 3 |" in report


def test_evaluation_cli_writes_json_and_report(tmp_path: Path) -> None:
    output = tmp_path / "evaluation.json"
    report = tmp_path / "evaluation.md"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "ops_copilot.evaluation_cli",
            "--output",
            str(output),
            "--report",
            str(report),
        ],
        check=False,
        capture_output=True,
        text=True,
        cwd=Path(__file__).resolve().parents[1],
    )

    assert result.returncode == 0, result.stderr
    assert output.exists()
    assert report.exists()
    assert json.loads(result.stdout)["cases"] == 3
