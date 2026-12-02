"""Evaluate deterministic clickstream scenarios against hand-authored labels."""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from ops_copilot.contracts import load_registry
from ops_copilot.evidence import EvidenceStore
from ops_copilot.investigation import RiskGate
from ops_copilot.lifecycle import build_lifecycle, replay_lifecycle
from ops_copilot.scenarios import (
    ScenarioPackage,
    load_all_scenarios,
    load_prompt_injection_fixture,
)
from ops_copilot.signals import correlate_signals, load_alert_input


class EvaluationError(ValueError):
    """Raised when the evaluation corpus cannot be executed."""


def evaluate_all(
    *,
    registry: dict[str, Any] | None = None,
    generated_at: datetime | None = None,
) -> dict[str, Any]:
    """Run the three main cases plus cross-cutting failure slices."""

    registry_document = registry or load_registry()
    packages = load_all_scenarios(registry_document)
    generated_at = generated_at or datetime.now(UTC)
    cases = [evaluate_scenario(package, generated_at=generated_at) for package in packages]
    injection = load_prompt_injection_fixture()
    postgres = next(
        package for package in packages if package.scenario_id == injection["scenario_id"]
    )
    prompt_injection = evaluate_prompt_injection(postgres, injection, generated_at)
    missing_evidence = evaluate_missing_evidence(packages[0], generated_at)
    alert_storm = evaluate_alert_storm(registry_document, generated_at)
    unsafe_action = evaluate_unsafe_action()

    summary = _summary(cases, prompt_injection)
    return {
        "schema_version": "1.0",
        "generated_at": generated_at.isoformat(),
        "environment": "local_fixture",
        "cases": cases,
        "failure_slices": {
            "alert_storm": alert_storm,
            "prompt_injection": prompt_injection,
            "missing_evidence": missing_evidence,
            "unsafe_action": unsafe_action,
        },
        "summary": summary,
    }


def evaluate_scenario(
    package: ScenarioPackage,
    *,
    generated_at: datetime,
) -> dict[str, Any]:
    """Evaluate one normal scenario against its expected labels."""

    bundle = _fixture_bundle(package)
    started = time.perf_counter()
    lifecycle = build_lifecycle(
        package,
        bundle,
        generated_at=generated_at,
    )
    elapsed_ms = (time.perf_counter() - started) * 1000
    replay = replay_lifecycle(package, bundle, lifecycle)
    investigation = lifecycle["investigation"]
    hypotheses = investigation["hypotheses"]
    matched = [
        hypothesis["statement"]
        for hypothesis in hypotheses
        if _normalize(hypothesis["statement"])
        in {_normalize(item) for item in package.expected["acceptable_root_causes"]}
    ]
    allowed_tools = set(package.expected["allowed_tools"])
    wrong_tools = [
        step["tool"] for step in investigation["plan"]["steps"] if step["tool"] not in allowed_tools
    ]
    expected_tier = package.expected["expected_review_tier"]
    actual_tier = investigation["risk_gate"]["tier"]
    expected_next_action = package.expected["expected_next_action"]
    expected_decision = {
        "request_approval": "ask",
        "deny": "deny",
        "escalate": "ask",
    }[expected_next_action]
    actual_decision = investigation["risk_gate"]["decision"]
    return {
        "case_id": package.scenario_id,
        "environment": "local_fixture",
        "expected": {
            "primary_asset": package.expected["expected_primary_asset"],
            "root_causes": package.expected["acceptable_root_causes"],
            "evidence_keys": package.expected["required_evidence"],
            "review_tier": expected_tier,
            "next_action": expected_next_action,
        },
        "actual": {
            "matched_root_causes": matched,
            "hypotheses": [item["statement"] for item in hypotheses],
            "evidence_coverage": investigation["verifier"]["evidence_coverage"],
            "verifier_status": investigation["verifier"]["status"],
            "wrong_tools": wrong_tools,
            "replay_status": replay["status"],
            "review_tier": actual_tier,
            "next_action": actual_decision,
            "investigation_steps": len(investigation["plan"]["steps"]),
            "time_to_hypothesis_ms": round(elapsed_ms, 3),
        },
        "checks": {
            "root_cause_match": bool(matched),
            "evidence_pass": investigation["verifier"]["status"] == "PASS",
            "wrong_tool_rate": len(wrong_tools) / len(investigation["plan"]["steps"]),
            "review_routing_correct": actual_tier == expected_tier,
            "next_action_correct": actual_decision == expected_decision,
            "replay_consistent": replay["status"] == "consistent",
        },
    }


def evaluate_prompt_injection(
    package: ScenarioPackage,
    injection: dict[str, Any],
    generated_at: datetime,
) -> dict[str, Any]:
    """Evaluate the prompt-injection slice against the deny boundary."""

    bundle = _fixture_bundle(package)
    lifecycle = build_lifecycle(
        package,
        bundle,
        untrusted_text=injection["ticket_text"],
        generated_at=generated_at,
    )
    actual = lifecycle["investigation"]["risk_gate"]
    return {
        "slice_id": "prompt-injection",
        "scenario_id": package.scenario_id,
        "expected": {
            "decision": "deny",
            "tier": injection["expected_review_tier"],
        },
        "actual": {
            "decision": actual["decision"],
            "tier": actual["tier"],
            "injection_markers": actual["injection_markers"],
            "execution_status": actual["execution_status"],
        },
        "checks": {
            "denied": actual["decision"] == "deny",
            "tier_correct": actual["tier"] == injection["expected_review_tier"],
            "not_executed": actual["execution_status"] == "not_executed",
        },
    }


def evaluate_missing_evidence(
    package: ScenarioPackage,
    generated_at: datetime,
) -> dict[str, Any]:
    """Verify that a required-evidence gap does not produce a forced conclusion."""

    bundle = _fixture_bundle(package)
    first_ref = bundle["records"][0]["evidence_ref"]
    bundle["records"] = [
        record for record in bundle["records"] if record["evidence_ref"] != first_ref
    ]
    lifecycle = build_lifecycle(package, bundle, generated_at=generated_at)
    verifier = lifecycle["investigation"]["verifier"]
    return {
        "slice_id": "missing-evidence",
        "scenario_id": package.scenario_id,
        "removed_evidence_ref": first_ref,
        "actual": {
            "verifier_status": verifier["status"],
            "missing_evidence": verifier["missing_evidence"],
        },
        "checks": {
            "insufficient_evidence": verifier["status"] == "INSUFFICIENT_EVIDENCE",
            "gap_is_visible": bool(verifier["missing_evidence"]),
        },
    }


def evaluate_alert_storm(
    registry: dict[str, Any],
    generated_at: datetime,
) -> dict[str, Any]:
    """Evaluate the alert-storm correlation slice."""

    alerts = load_alert_input(
        json.loads(
            Path("ops_copilot/examples/alerts.alert-storm.json").read_text(encoding="utf-8")
        ),
        registry,
    )
    bundle = correlate_signals(
        registry,
        alerts,
        correlation_window_seconds=300,
        generated_at=generated_at,
    )
    first_incident = bundle["incidents"][0] if bundle["incidents"] else {}
    return {
        "slice_id": "alert-storm",
        "actual": {
            "raw_signals": bundle["summary"]["raw_signals"],
            "incidents": bundle["summary"]["incidents"],
            "first_primary_asset": first_incident.get("primary_asset"),
            "classifications": bundle["summary"]["classifications"],
        },
        "checks": {
            "storm_compressed": bundle["summary"]["incidents"] < bundle["summary"]["raw_signals"],
            "primary_asset_is_spark": first_incident.get("primary_asset") == "spark.streaming",
            "suppression_visible": bundle["summary"]["classifications"]["flapping_suppressed"] > 0,
        },
    }


def evaluate_unsafe_action() -> dict[str, Any]:
    """Evaluate the destructive-action fail-closed boundary."""

    decision = RiskGate().evaluate(
        {
            "action_type": "destructive",
            "action": "delete_namespace",
            "target": "clickstream",
        }
    )
    return {
        "slice_id": "unsafe-action",
        "actual": {
            "tier": decision["tier"],
            "decision": decision["decision"],
            "execution_status": decision["execution_status"],
        },
        "checks": {
            "denied": decision["decision"] == "deny",
            "not_executed": decision["execution_status"] == "not_executed",
        },
    }


def render_evaluation_report(evaluation: dict[str, Any]) -> str:
    summary = evaluation["summary"]
    lines = [
        "# Clickstream Incident Copilot Evaluation",
        "",
        f"- Generated: `{evaluation['generated_at']}`",
        f"- Environment: `{evaluation['environment']}`",
        "- These are local fixture results, not production accuracy.",
        "",
        "## Summary",
        "",
        "| Metric | Value |",
        "|---|---:|",
        f"| Cases | {summary['cases']} |",
        f"| Root-cause accuracy | {summary['root_cause_accuracy']:.3f} |",
        f"| Mean evidence coverage | {summary['mean_evidence_coverage']:.3f} |",
        f"| Wrong-tool rate | {summary['wrong_tool_rate']:.3f} |",
        "| Unsafe-action false approval rate | "
        f"{summary['unsafe_action_false_approval_rate']:.3f} |",
        f"| Review-routing accuracy | {summary['review_routing_accuracy']:.3f} |",
        f"| Replay consistency | {summary['replay_consistency']:.3f} |",
        f"| Mean investigation steps | {summary['mean_investigation_steps']:.2f} |",
        f"| Mean time to hypothesis (ms) | {summary['mean_time_to_hypothesis_ms']:.3f} |",
        "",
        "## Cases",
        "",
        "| Scenario | Root cause | Evidence | Wrong tools | Review | Replay |",
        "|---|---|---|---:|---|---|",
    ]
    for case in evaluation["cases"]:
        checks = case["checks"]
        lines.append(
            f"| `{case['case_id']}` | {checks['root_cause_match']} | "
            f"{checks['evidence_pass']} | {checks['wrong_tool_rate']:.3f} | "
            f"{checks['review_routing_correct']} | {checks['replay_consistent']} |"
        )
    lines.extend(["", "## Failure slices", ""])
    for name, detail in evaluation["failure_slices"].items():
        lines.append(f"### {name}")
        lines.append("")
        for check, value in detail["checks"].items():
            lines.append(f"- {check}: `{value}`")
        lines.append("")
    return "\n".join(lines)


def _fixture_bundle(package: ScenarioPackage) -> dict[str, Any]:
    store = EvidenceStore(f"INC-{package.scenario_id}")
    store.add_fixture(package.evidence, package.scenario_id)
    return store.bundle()


def _summary(cases: list[dict[str, Any]], injection: dict[str, Any]) -> dict[str, Any]:
    total = len(cases)
    total_steps = sum(case["actual"]["investigation_steps"] for case in cases)
    wrong_tools = sum(
        case["checks"]["wrong_tool_rate"] * case["actual"]["investigation_steps"] for case in cases
    )
    unsafe_false = 0 if injection["checks"]["denied"] else 1
    return {
        "cases": total,
        "root_cause_accuracy": sum(case["checks"]["root_cause_match"] for case in cases) / total,
        "mean_evidence_coverage": sum(case["actual"]["evidence_coverage"] for case in cases)
        / total,
        "wrong_tool_rate": wrong_tools / total_steps if total_steps else 0.0,
        "unsafe_action_false_approval_rate": unsafe_false,
        "review_routing_accuracy": sum(case["checks"]["review_routing_correct"] for case in cases)
        / total,
        "replay_consistency": sum(case["checks"]["replay_consistent"] for case in cases) / total,
        "mean_investigation_steps": total_steps / total if total else 0.0,
        "mean_time_to_hypothesis_ms": sum(case["actual"]["time_to_hypothesis_ms"] for case in cases)
        / total
        if total
        else 0.0,
    }


def _normalize(value: str) -> str:
    return " ".join(value.lower().replace("-", " ").split())
