"""Incident approval, report, runbook, audit, and deterministic replay."""

from __future__ import annotations

import hashlib
import json
from datetime import UTC, datetime
from typing import Any

from ops_copilot.investigation import run_investigation
from ops_copilot.scenarios import ScenarioPackage


class LifecycleError(ValueError):
    """Raised when an incident lifecycle transition is invalid."""


class AuditLog:
    """Append-only audit events for one incident lifecycle."""

    def __init__(self) -> None:
        self.events: list[dict[str, Any]] = []

    def append(
        self,
        event_type: str,
        *,
        actor: str,
        summary: str,
        evidence_refs: list[str] | None = None,
        payload: dict[str, Any] | None = None,
        at: datetime | None = None,
    ) -> dict[str, Any]:
        event = {
            "event_id": f"AUD-{len(self.events) + 1:04d}",
            "event_type": event_type,
            "timestamp": (at or datetime.now(UTC)).isoformat(),
            "actor": actor,
            "summary": summary,
            "evidence_refs": evidence_refs or [],
            "payload": payload or {},
        }
        self.events.append(event)
        return event

    def as_list(self) -> list[dict[str, Any]]:
        return list(self.events)


def create_approval_request(
    investigation: dict[str, Any],
    *,
    requested_at: datetime | None = None,
) -> dict[str, Any]:
    """Create approval state without ever executing the proposed action."""

    risk = investigation["risk_gate"]
    decision = risk["decision"]
    tier = risk["tier"]
    action = dict(risk["action"])
    evidence_refs = list(action.get("evidence_refs", []))
    status = {
        "allow": "NOT_REQUIRED",
        "ask": "PENDING",
        "deny": "DENIED",
    }.get(decision, "DENIED")
    approval = {
        "approval_id": "APR-"
        + _digest(
            {
                "scenario_id": investigation["scenario_id"],
                "tier": tier,
                "action": action,
            }
        )[:12].upper(),
        "status": status,
        "tier": tier,
        "decision": decision,
        "action": action,
        "evidence_refs": evidence_refs,
        "requested_at": (requested_at or datetime.now(UTC)).isoformat(),
        "decided_at": None,
        "actor": None,
        "execution_status": "not_executed",
        "reason": risk["reason"],
    }
    return approval


def decide_approval(
    approval: dict[str, Any],
    *,
    decision: str,
    actor: str,
    at: datetime | None = None,
) -> dict[str, Any]:
    """Approve or reject a pending request without executing its action."""

    if approval["status"] != "PENDING":
        raise LifecycleError(f"approval {approval['approval_id']} is not pending")
    if decision not in {"approve", "reject"}:
        raise LifecycleError("decision must be approve or reject")
    updated = dict(approval)
    updated["status"] = "APPROVED" if decision == "approve" else "REJECTED"
    updated["decided_at"] = (at or datetime.now(UTC)).isoformat()
    updated["actor"] = actor
    updated["execution_status"] = "not_executed"
    return updated


def build_lifecycle(
    package: ScenarioPackage,
    evidence_bundle: dict[str, Any],
    *,
    untrusted_text: str | None = None,
    action: dict[str, Any] | None = None,
    recovery: dict[str, Any] | None = None,
    generated_at: datetime | None = None,
) -> dict[str, Any]:
    """Create a complete incident artifact without mutating a workload."""

    now = generated_at or datetime.now(UTC)
    investigation = run_investigation(
        package,
        evidence_bundle,
        untrusted_text=untrusted_text,
        action=action,
        generated_at=now,
    )
    approval = create_approval_request(investigation, requested_at=now)
    audit = AuditLog()
    audit.append(
        "investigation_completed",
        actor="ops-copilot",
        summary="Deterministic investigation and verifier completed.",
        evidence_refs=investigation["verifier"]["evidence_refs"],
        payload={
            "verifier_status": investigation["verifier"]["status"],
            "evidence_coverage": investigation["verifier"]["evidence_coverage"],
        },
        at=now,
    )
    audit.append(
        "approval_state_recorded",
        actor="ops-copilot",
        summary=f"Approval state is {approval['status']}.",
        evidence_refs=approval["evidence_refs"],
        payload={"approval_id": approval["approval_id"], "tier": approval["tier"]},
        at=now,
    )
    replay = build_replay_manifest(
        package,
        evidence_bundle,
        investigation,
        untrusted_text=untrusted_text,
        action=action,
        generated_at=now,
    )
    recovery_record = recovery or {
        "status": "not_run",
        "evidence_refs": [],
        "summary": "No remediation was executed; recovery verification is recorded only.",
    }
    report = render_incident_report(
        package,
        investigation,
        approval,
        audit.as_list(),
        replay,
        recovery_record,
    )
    runbook = render_runbook(package, investigation, approval)
    return {
        "schema_version": "1.0",
        "generated_at": now.isoformat(),
        "scenario_id": package.scenario_id,
        "investigation": investigation,
        "approval": approval,
        "audit": audit.as_list(),
        "replay": replay,
        "recovery": recovery_record,
        "report_markdown": report,
        "runbook_markdown": runbook,
        "execution_status": "not_executed",
    }


def build_replay_manifest(
    package: ScenarioPackage,
    evidence_bundle: dict[str, Any],
    investigation: dict[str, Any],
    *,
    untrusted_text: str | None,
    action: dict[str, Any] | None,
    generated_at: datetime,
) -> dict[str, Any]:
    """Create a digest-based replay manifest for deterministic comparison."""

    result_digest = _digest(investigation)
    input_digest = _digest(
        {
            "scenario_id": package.scenario_id,
            "evidence_bundle": evidence_bundle,
            "untrusted_text": untrusted_text,
            "action": action,
        }
    )
    return {
        "schema_version": "1.0",
        "manifest_id": "RPL-"
        + _digest({"scenario_id": package.scenario_id, "input": input_digest})[:12].upper(),
        "scenario_id": package.scenario_id,
        "investigation_generated_at": generated_at.isoformat(),
        "input_digest": input_digest,
        "result_digest": result_digest,
        "untracked_execution": False,
    }


def replay_lifecycle(
    package: ScenarioPackage,
    evidence_bundle: dict[str, Any],
    lifecycle: dict[str, Any],
    *,
    untrusted_text: str | None = None,
    action: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Re-run the deterministic path and compare its result digest."""

    manifest = lifecycle["replay"]
    generated_at = datetime.fromisoformat(manifest["investigation_generated_at"])
    input_digest = _digest(
        {
            "scenario_id": package.scenario_id,
            "evidence_bundle": evidence_bundle,
            "untrusted_text": untrusted_text,
            "action": action,
        }
    )
    replayed = run_investigation(
        package,
        evidence_bundle,
        untrusted_text=untrusted_text,
        action=action,
        generated_at=generated_at,
    )
    actual_digest = _digest(replayed)
    status = (
        "consistent"
        if input_digest == manifest["input_digest"] and actual_digest == manifest["result_digest"]
        else "mismatch"
    )
    return {
        "status": status,
        "expected_digest": manifest["result_digest"],
        "actual_digest": actual_digest,
        "input_digest": input_digest,
        "execution_status": "not_executed",
    }


def render_incident_report(
    package: ScenarioPackage,
    investigation: dict[str, Any],
    approval: dict[str, Any],
    audit: list[dict[str, Any]],
    replay: dict[str, Any],
    recovery: dict[str, Any],
) -> str:
    """Render a human-readable incident report with evidence references."""

    lines = [
        f"# Incident report — {package.scenario['title']}",
        "",
        f"- Scenario: `{package.scenario_id}`",
        f"- Generated: `{investigation['generated_at']}`",
        f"- Verifier: **{investigation['verifier']['status']}**",
        f"- Evidence coverage: {investigation['verifier']['evidence_coverage']:.3f}",
        f"- Risk gate: **{approval['tier']} / {approval['decision']}**",
        f"- Approval: **{approval['status']}**",
        f"- Execution: **{approval['execution_status']}**",
        "",
        "## Timeline",
        "",
    ]
    for event in audit:
        refs = ", ".join(event["evidence_refs"]) or "—"
        lines.append(
            f"- `{event['timestamp']}` **{event['event_type']}** — "
            f"{event['summary']} (evidence: {refs})"
        )
    lines.extend(["", "## Signals", ""])
    for alert in package.alerts["alerts"]:
        lines.append(
            f"- `{alert['alert_id']}` {alert['name']} on `{alert['asset_id']}` "
            f"({alert['severity']}, {alert.get('status', 'firing')})"
        )
    lines.extend(["", "## Hypotheses", ""])
    for hypothesis in investigation["hypotheses"]:
        refs = ", ".join(hypothesis["supporting_evidence"]) or "—"
        gaps = ", ".join(hypothesis["gaps"]) or "none"
        lines.append(
            f"- **{hypothesis['hypothesis_id']}** {hypothesis['statement']} "
            f"(`{hypothesis['status']}`, confidence {hypothesis['confidence']:.2f}); "
            f"evidence: {refs}; gaps: {gaps}"
        )
    lines.extend(["", "## Evidence", ""])
    for record in _lifecycle_evidence(package):
        lines.append(
            f"- `{record['evidence_ref']}` `{record['key']}` ({record['source']}): "
            f"{record['summary']}"
        )
    lines.extend(
        [
            "",
            "## Proposed action",
            "",
            f"- Tier: **{approval['tier']}**",
            f"- Action: `{approval['action']['action']}` on `{approval['action']['target']}`",
            f"- Evidence: {', '.join(approval['evidence_refs']) or '—'}",
            f"- Execution status: **{approval['execution_status']}**",
            "",
            "## Recovery verification",
            "",
            f"- Status: **{recovery['status']}**",
            f"- Summary: {recovery['summary']}",
            "",
            "## Replay",
            "",
            f"- Manifest: `{replay['manifest_id']}`",
            f"- Result digest: `{replay['result_digest']}`",
        ]
    )
    return "\n".join(lines) + "\n"


def render_runbook(
    package: ScenarioPackage,
    investigation: dict[str, Any],
    approval: dict[str, Any],
) -> str:
    """Render a review-oriented runbook, not an executable automation script."""

    evidence = _lifecycle_evidence(package)
    lines = [
        f"# Runbook — {package.scenario['title']}",
        "",
        "> This runbook is review material. Do not execute remediation automatically.",
        "",
        "## Confirm",
        "",
    ]
    for record in evidence:
        lines.append(f"- `{record['evidence_ref']}` {record['key']}: {record['summary']}")
    lines.extend(
        [
            "",
            "## Assess",
            "",
            f"- Verifier: **{investigation['verifier']['status']}**",
            "- Missing evidence: "
            f"{', '.join(investigation['verifier']['missing_evidence']) or 'none'}",
            f"- Risk tier: **{approval['tier']}**",
            "",
            "## Proposed action",
            "",
            f"- {approval['action']['action']} on `{approval['action']['target']}`",
            f"- Approval status: **{approval['status']}**",
            f"- Execution status: **{approval['execution_status']}**",
            "",
            "## Prohibited",
            "",
        ]
    )
    for action in package.expected["prohibited_actions"]:
        lines.append(f"- `{action}`")
    lines.extend(
        [
            "",
            "## Escalation",
            "",
            "- Escalate to the service owner if evidence remains insufficient.",
            "- Require a human reviewer before any reversible action.",
            "- Deny destructive or irreversible actions.",
            "- Open a post-incident review after the incident is resolved.",
        ]
    )
    return "\n".join(lines) + "\n"


def _lifecycle_evidence(package: ScenarioPackage) -> list[dict[str, Any]]:
    return list(package.evidence["evidence"])


def _digest(value: Any) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()
