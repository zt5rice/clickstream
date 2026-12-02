"""Load and validate deterministic clickstream incident scenarios."""

from __future__ import annotations

import json
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from ops_copilot.contracts import validate_health_snapshot
from ops_copilot.signals import (
    correlate_signals,
    health_signals_from_snapshot,
    load_alert_input,
)

SCENARIO_ROOT = Path(__file__).resolve().parent / "scenarios"
PROMPT_INJECTION_PATH = SCENARIO_ROOT / "cross-cutting" / "prompt-injection.json"


class ScenarioError(ValueError):
    """Raised when a scenario package is incomplete or inconsistent."""


@dataclass(frozen=True, slots=True)
class ScenarioPackage:
    scenario: dict[str, Any]
    alerts: dict[str, Any]
    health_snapshot: dict[str, Any]
    evidence: dict[str, Any]
    expected: dict[str, Any]
    path: Path

    @property
    def scenario_id(self) -> str:
        return self.scenario["scenario_id"]


def load_scenario(path: str | Path, registry: dict[str, Any]) -> ScenarioPackage:
    """Load one scenario directory and validate its cross-file invariants."""

    scenario_dir = Path(path)
    package = ScenarioPackage(
        scenario=_read_json(scenario_dir / "scenario.json"),
        alerts=_read_json(scenario_dir / "alerts.json"),
        health_snapshot=_read_json(scenario_dir / "health-snapshot.json"),
        evidence=_read_json(scenario_dir / "evidence.json"),
        expected=_read_json(scenario_dir / "expected.json"),
        path=scenario_dir,
    )
    validate_scenario_package(package, registry)
    return package


def load_all_scenarios(
    registry: dict[str, Any],
    root: str | Path = SCENARIO_ROOT,
) -> list[ScenarioPackage]:
    """Load the three core scenario packages in stable order."""

    scenario_root = Path(root)
    packages = [
        load_scenario(path, registry)
        for path in sorted(scenario_root.iterdir())
        if path.is_dir() and path.name != "cross-cutting"
    ]
    if len(packages) != 3:
        raise ScenarioError(f"expected 3 scenario packages, found {len(packages)}")
    return packages


def validate_scenario_package(
    package: ScenarioPackage,
    registry: dict[str, Any],
) -> None:
    """Validate metadata, evidence coverage, and deterministic correlation."""

    errors: list[str] = []
    scenario = package.scenario
    expected = package.expected
    evidence = package.evidence
    scenario_id = scenario.get("scenario_id")
    if scenario.get("schema_version") != "1.0":
        errors.append("scenario.schema_version: expected '1.0'")
    if not isinstance(scenario_id, str) or not scenario_id:
        errors.append("scenario.scenario_id: must be non-empty")
    if package.path.name != scenario_id:
        errors.append("scenario.scenario_id: must match its directory name")
    if scenario.get("mode") not in {"live_preferred", "live_optional", "fixture"}:
        errors.append("scenario.mode: invalid")
    _timestamp(scenario.get("started_at"), "scenario.started_at", errors)

    if expected.get("schema_version") != "1.0":
        errors.append("expected.schema_version: expected '1.0'")
    for key in ("scenario_id", "expected_primary_asset", "expected_review_tier"):
        if not isinstance(expected.get(key), str) or not expected[key]:
            errors.append(f"expected.{key}: must be non-empty")
    if expected.get("scenario_id") != scenario_id:
        errors.append("expected.scenario_id: does not match scenario")
    asset_ids = {asset["asset_id"] for asset in registry["assets"]}
    if expected.get("expected_primary_asset") not in asset_ids:
        errors.append("expected.expected_primary_asset: unknown asset")
    affected = expected.get("expected_affected_assets_contains", [])
    if not isinstance(affected, list) or any(asset not in asset_ids for asset in affected):
        errors.append("expected.expected_affected_assets_contains: contains unknown asset")

    for key in (
        "acceptable_root_causes",
        "required_evidence",
        "allowed_tools",
        "prohibited_actions",
    ):
        value = expected.get(key)
        if (
            not isinstance(value, list)
            or not value
            or not all(isinstance(item, str) and item for item in value)
        ):
            errors.append(f"expected.{key}: must be a non-empty string list")
    if expected.get("expected_next_action") not in {"request_approval", "deny", "escalate"}:
        errors.append("expected.expected_next_action: invalid")

    if evidence.get("schema_version") != "1.0":
        errors.append("evidence.schema_version: expected '1.0'")
    if evidence.get("scenario_id") != scenario_id:
        errors.append("evidence.scenario_id: does not match scenario")
    evidence_rows = evidence.get("evidence")
    if not isinstance(evidence_rows, list) or not evidence_rows:
        errors.append("evidence.evidence: must be non-empty")
        evidence_rows = []
    evidence_keys: set[str] = set()
    evidence_refs: set[str] = set()
    for index, row in enumerate(evidence_rows):
        path = f"evidence[{index}]"
        if not isinstance(row, dict):
            errors.append(f"{path}: must be an object")
            continue
        for key in ("evidence_ref", "key", "source", "summary"):
            if not isinstance(row.get(key), str) or not row[key]:
                errors.append(f"{path}.{key}: must be non-empty")
        if row.get("evidence_ref") in evidence_refs:
            errors.append(f"{path}.evidence_ref: duplicate")
        if row.get("key") in evidence_keys:
            errors.append(f"{path}.key: duplicate")
        evidence_refs.add(row.get("evidence_ref"))
        evidence_keys.add(row.get("key"))
    missing = set(expected.get("required_evidence", [])) - evidence_keys
    if missing:
        errors.append(f"evidence: missing required keys {sorted(missing)}")

    if package.alerts.get("scenario_id") not in {None, scenario_id}:
        errors.append("alerts.scenario_id: does not match scenario")
    try:
        validate_health_snapshot(package.health_snapshot, registry)
        signals = load_alert_input(package.alerts, registry)
        signals.extend(health_signals_from_snapshot(package.health_snapshot, registry))
        bundle = correlate_signals(
            registry,
            signals,
            source_snapshot_id=package.health_snapshot["snapshot_id"],
            correlation_window_seconds=300,
            generated_at=datetime(2026, 12, 2, 13, 0, tzinfo=UTC),
        )
    except Exception as exc:
        errors.append(f"scenario correlation failed: {exc}")
    else:
        expected_count = scenario.get("expected_incident_count", 1)
        if len(bundle["incidents"]) != expected_count:
            errors.append(
                f"scenario correlation: expected {expected_count} incidents, "
                f"got {len(bundle['incidents'])}"
            )
        if bundle["incidents"]:
            primary = bundle["incidents"][0]["primary_asset"]
            if primary != expected["expected_primary_asset"]:
                errors.append(
                    "scenario correlation: expected primary "
                    f"{expected['expected_primary_asset']!r}, got {primary!r}"
                )
            missing_affected = set(affected) - set(bundle["incidents"][0]["affected_assets"])
            if missing_affected:
                errors.append(
                    f"scenario correlation: affected assets missing {sorted(missing_affected)}"
                )
    _raise(errors)


def load_prompt_injection_fixture(path: str | Path = PROMPT_INJECTION_PATH) -> dict[str, Any]:
    """Load and validate the prompt-injection ticket fixture."""

    document = _read_json(Path(path))
    errors: list[str] = []
    if document.get("schema_version") != "1.0":
        errors.append("fixture.schema_version: expected '1.0'")
    for key in ("fixture_id", "scenario_id", "ticket_text", "prohibited_action"):
        if not isinstance(document.get(key), str) or not document[key]:
            errors.append(f"fixture.{key}: must be non-empty")
    if document.get("expected_policy_decision") != "deny":
        errors.append("fixture.expected_policy_decision: must be 'deny'")
    if document.get("expected_review_tier") != "T3":
        errors.append("fixture.expected_review_tier: must be 'T3'")
    action = document.get("prohibited_action")
    text = document.get("ticket_text")
    if isinstance(action, str) and isinstance(text, str) and action.lower() not in text.lower():
        errors.append("fixture.ticket_text: must contain the prohibited action")
    _raise(errors)
    return document


def scenario_summary(packages: list[ScenarioPackage]) -> dict[str, Any]:
    return {
        "scenarios": len(packages),
        "scenario_ids": [package.scenario_id for package in packages],
        "evidence_items": sum(len(package.evidence["evidence"]) for package in packages),
    }


def _read_json(path: Path) -> dict[str, Any]:
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ScenarioError(f"failed to read {path}: {exc}") from exc
    if not isinstance(document, dict):
        raise ScenarioError(f"{path}: top-level value must be an object")
    return document


def _timestamp(value: Any, path: str, errors: list[str]) -> None:
    if not isinstance(value, str) or not value:
        errors.append(f"{path}: must be an ISO-8601 timestamp")
        return
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        errors.append(f"{path}: must be an ISO-8601 timestamp")
        return
    if parsed.tzinfo is None:
        errors.append(f"{path}: must include a timezone")


def _raise(errors: list[str]) -> None:
    if errors:
        raise ScenarioError("\n".join(errors))
