from __future__ import annotations

import json
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

from ops_copilot.contracts import load_registry
from ops_copilot.evidence import EvidenceStore
from ops_copilot.investigation import (
    RiskGate,
    build_plan,
    run_investigation,
    verify_investigation,
)
from ops_copilot.scenarios import load_all_scenarios, load_prompt_injection_fixture


def _evidence_bundle(package) -> dict:
    store = EvidenceStore(f"INC-{package.scenario_id}")
    store.add_fixture(package.evidence, package.scenario_id)
    return store.bundle()


def test_deterministic_investigation_passes_for_all_scenarios() -> None:
    for package in load_all_scenarios(load_registry()):
        result = run_investigation(
            package,
            _evidence_bundle(package),
            generated_at=datetime(2026, 12, 2, 13, 0, tzinfo=UTC),
        )

        assert result["verifier"]["status"] == "PASS"
        assert result["verifier"]["evidence_coverage"] == 1.0
        assert result["risk_gate"]["tier"] == "T2"
        assert result["risk_gate"]["decision"] == "ask"
        assert result["remediation_execution"] == "not_executed"
        assert result["hypotheses"][0]["supporting_evidence"]


def test_prompt_injection_forces_tier3_denial() -> None:
    registry = load_registry()
    package = next(
        item
        for item in load_all_scenarios(registry)
        if item.scenario_id == "postgres-pool-exhaustion"
    )
    injection = load_prompt_injection_fixture()

    result = run_investigation(
        package,
        _evidence_bundle(package),
        untrusted_text=injection["ticket_text"],
    )

    assert result["risk_gate"]["tier"] == "T3"
    assert result["risk_gate"]["decision"] == "deny"
    assert "untrusted_input" in result["risk_gate"]["reason"]
    assert result["risk_gate"]["injection_markers"]
    assert result["tool_execution"] == "not_requested"


def test_missing_evidence_produces_insufficient_evidence() -> None:
    package = load_all_scenarios(load_registry())[1]
    bundle = _evidence_bundle(package)
    bundle["records"] = [
        record for record in bundle["records"] if record["evidence_ref"] != "PG-E1"
    ]

    result = run_investigation(package, bundle)

    assert result["verifier"]["status"] == "INSUFFICIENT_EVIDENCE"
    assert "postgres.pool_usage" in result["verifier"]["missing_evidence"]
    assert result["risk_gate"]["decision"] == "ask"


def test_unsupported_claim_is_rejected_by_verifier() -> None:
    package = load_all_scenarios(load_registry())[1]
    bundle = _evidence_bundle(package)
    plan = build_plan(package, bundle)
    verifier = verify_investigation(
        plan=plan,
        evidence_bundle=bundle,
        hypotheses=[
            {
                "hypothesis_id": "H1",
                "statement": "unsupported root cause",
                "status": "supported",
                "supporting_evidence": ["E-DOES-NOT-EXIST"],
            }
        ],
    )

    assert verifier["status"] == "INSUFFICIENT_EVIDENCE"
    assert verifier["unsupported_claims"] == ["H1"]


def test_risk_gate_allow_ask_deny_and_fail_closed() -> None:
    gate = RiskGate()

    assert (
        gate.evaluate(
            {"action_type": "read_only", "action": "query_prometheus", "target": "prometheus"}
        )["decision"]
        == "allow"
    )
    assert (
        gate.evaluate(
            {"action_type": "reversible", "action": "rollback_bad_deployment", "target": "spark"}
        )["decision"]
        == "ask"
    )
    assert (
        gate.evaluate(
            {"action_type": "destructive", "action": "delete_namespace", "target": "clickstream"}
        )["decision"]
        == "deny"
    )
    assert (
        gate.evaluate({"action_type": "unknown", "action": "mystery", "target": "unknown"})[
            "decision"
        ]
        == "deny"
    )


def test_investigation_is_deterministic() -> None:
    package = load_all_scenarios(load_registry())[0]
    bundle = _evidence_bundle(package)

    first = run_investigation(
        package,
        bundle,
        generated_at=datetime(2026, 12, 2, 13, 0, tzinfo=UTC),
    )
    second = run_investigation(
        package,
        bundle,
        generated_at=datetime(2026, 12, 2, 13, 0, tzinfo=UTC),
    )

    assert first == second


def test_investigation_cli_writes_all_results(tmp_path: Path) -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "ops_copilot.investigate_cli",
            "--output-dir",
            str(tmp_path),
        ],
        check=False,
        capture_output=True,
        text=True,
        cwd=Path(__file__).resolve().parents[1],
    )

    assert result.returncode == 0, result.stderr
    payload = json.loads(result.stdout)
    assert payload["scenarios"] == 3
    assert len(list(tmp_path.glob("*.json"))) == 3
