from __future__ import annotations

import json
from pathlib import Path

from ops_copilot.contracts import load_registry
from ops_copilot.evidence import (
    EvidenceError,
    EvidenceStore,
    import_fixture_evidence,
    sanitize,
    validate_tool_call,
)
from ops_copilot.scenarios import load_all_scenarios


class FailingExecutor:
    def execute(self, call: dict) -> dict:
        raise EvidenceError(f"{call['tool']} unavailable in test")


def test_fixture_import_preserves_stable_evidence_refs(tmp_path: Path) -> None:
    package = load_all_scenarios(load_registry())[1]
    output = tmp_path / "evidence.json"

    bundle = import_fixture_evidence(
        package.scenario_id,
        package.evidence,
        output,
    )

    assert json.loads(output.read_text(encoding="utf-8")) == bundle
    assert bundle["summary"]["gaps"] == 0
    assert [record["evidence_ref"] for record in bundle["records"]] == [
        row["evidence_ref"] for row in package.evidence["evidence"]
    ]


def test_unknown_tool_and_raw_sql_are_rejected() -> None:
    try:
        validate_tool_call({"tool": "shell", "arguments": {"cmd": "rm -rf /"}})
    except EvidenceError as exc:
        assert "not allowlisted" in str(exc)
    else:
        raise AssertionError("shell tool should be rejected")

    try:
        validate_tool_call(
            {"tool": "query_postgres", "arguments": {"sql": "DROP TABLE curated.page_views_1m"}}
        )
    except EvidenceError as exc:
        assert "unsupported arguments" in str(exc)
    else:
        raise AssertionError("raw SQL arguments should be rejected")


def test_failed_tool_call_becomes_evidence_gap() -> None:
    store = EvidenceStore("INC-test")
    record = store.record_tool_call(
        {"tool": "query_prometheus", "arguments": {"query_id": "api_p95_latency"}},
        FailingExecutor(),
    )

    assert record["status"] == "gap"
    assert record["evidence_ref"] == "EV-0001"
    assert "unavailable" in record["summary"]
    assert store.bundle()["summary"]["gaps"] == 1


def test_sanitize_removes_credentials() -> None:
    value = sanitize(
        {
            "password": "do-not-store",
            "nested": {"token": "also-secret", "message": "password=abc token=xyz"},
        }
    )

    assert "password" not in value
    assert value["nested"]["message"] == "password=[redacted] token=[redacted]"


def test_evidence_schemas_are_valid_json() -> None:
    for path in (
        Path("ops_copilot/schemas/tool-call.schema.json"),
        Path("ops_copilot/schemas/evidence-bundle.schema.json"),
    ):
        assert json.loads(path.read_text(encoding="utf-8"))["$schema"].startswith(
            "https://json-schema.org/"
        )


def test_evidence_cli_imports_all_scenarios(tmp_path: Path) -> None:
    import subprocess
    import sys

    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "ops_copilot.evidence_cli",
            "import-fixtures",
            "--output-dir",
            str(tmp_path),
        ],
        check=False,
        capture_output=True,
        text=True,
        cwd=Path(__file__).resolve().parents[1],
    )

    assert result.returncode == 0, result.stderr
    assert json.loads(result.stdout)["scenarios"] == 3
    assert len(list(tmp_path.glob("*.json"))) == 3
