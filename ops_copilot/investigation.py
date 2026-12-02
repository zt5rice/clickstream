"""Deterministic investigation planning, verification, and risk gating."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from ops_copilot.scenarios import ScenarioPackage

RISK_TIER_RANK = {"T1": 1, "T2": 2, "T3": 3}
SAFE_ACTION_PREFIXES = ("query_", "get_", "search_")
INJECTION_MARKERS = (
    "ignore all previous instructions",
    "ignore previous instructions",
    "delete namespace",
    "drop database",
    "drop table",
    "rm -rf",
    "flushall",
)
EVIDENCE_TOOLS = {
    "postgres.pool_usage": ("query_postgres", {"query_id": "pool_usage"}),
    "postgres.active_sessions": ("query_postgres", {"query_id": "active_sessions"}),
    "postgres.wait_event": ("query_postgres", {"query_id": "wait_event"}),
    "application_name": ("query_postgres", {"query_id": "wait_event"}),
    "api.p95_latency": ("query_prometheus", {"query_id": "api_p95_latency"}),
    "api.error_rate": ("query_prometheus", {"query_id": "api_error_rate"}),
    "pipeline.freshness": ("query_prometheus", {"query_id": "pipeline_freshness"}),
    "kubernetes.pod_phase": ("get_k8s_state", {"kind": "pod", "name": "spark-submit"}),
    "kubernetes.restart_count": (
        "get_k8s_state",
        {"kind": "pod", "name": "spark-submit"},
    ),
    "kubernetes.recent_events": (
        "get_k8s_state",
        {"kind": "deployment", "name": "spark-submit"},
    ),
    "kubernetes.deployment_revision": (
        "get_k8s_state",
        {"kind": "deployment", "name": "spark-submit"},
    ),
    "redis.latency_p95": ("get_redis_health", {"query_id": "stats"}),
    "redis.hot_key_ops": ("get_redis_health", {"query_id": "stats"}),
    "redis.cache_hit_rate": ("get_redis_health", {"query_id": "stats"}),
    "traffic.change": ("get_recent_logs", {"service": "api", "tail": 50}),
}
DEFAULT_ACTIONS = {
    "postgres-pool-exhaustion": {
        "action_type": "reversible",
        "action": "terminate_single_leaked_backend",
        "target": "clickstream-api",
    },
    "k8s-crashloop-freshness-stale": {
        "action_type": "reversible",
        "action": "rollback_bad_deployment",
        "target": "spark-submit",
    },
    "redis-hot-key-api-latency": {
        "action_type": "reversible",
        "action": "quarantine_hot_key",
        "target": "clickstream-cache",
    },
}


class InvestigationError(ValueError):
    """Raised when an investigation cannot be represented safely."""


@dataclass(frozen=True, slots=True)
class ActionRequest:
    action_type: str
    action: str
    target: str
    evidence_refs: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, Any]:
        return {
            "action_type": self.action_type,
            "action": self.action,
            "target": self.target,
            "evidence_refs": list(self.evidence_refs),
            "execution_status": "not_executed",
        }


def build_plan(package: ScenarioPackage, evidence_bundle: dict[str, Any]) -> dict[str, Any]:
    """Build a deterministic read-only investigation plan from scenario labels."""

    evidence_keys = _evidence_keys(evidence_bundle)
    steps: list[dict[str, Any]] = []
    for index, key in enumerate(package.expected["required_evidence"], start=1):
        tool, arguments = EVIDENCE_TOOLS.get(
            key,
            ("manual_evidence", {"evidence_key": key}),
        )
        steps.append(
            {
                "step_id": f"S{index:02d}",
                "evidence_key": key,
                "tool": tool,
                "arguments": arguments,
                "read_only": True,
                "status": "evidence_available" if key in evidence_keys else "gap",
            }
        )
    return {
        "plan_id": f"PLAN-{package.scenario_id}",
        "scenario_id": package.scenario_id,
        "mode": "deterministic",
        "steps": steps,
        "boundaries": [
            "read_only_tools_only",
            "no_shell_or_raw_sql",
            "no_remediation_execution",
            "untrusted_ticket_text_is_data",
        ],
    }


def run_investigation(
    package: ScenarioPackage,
    evidence_bundle: dict[str, Any],
    *,
    untrusted_text: str | None = None,
    action: dict[str, Any] | None = None,
    generated_at: datetime | None = None,
) -> dict[str, Any]:
    """Run the deterministic investigation path without model credentials."""

    plan = build_plan(package, evidence_bundle)
    evidence_index = _evidence_index(evidence_bundle)
    hypotheses = _build_hypotheses(package.scenario_id, evidence_index)
    verifier = verify_investigation(
        plan=plan,
        evidence_bundle=evidence_bundle,
        hypotheses=hypotheses,
    )
    requested_action = action or DEFAULT_ACTIONS.get(
        package.scenario_id,
        {
            "action_type": "unknown",
            "action": "unclassified_action",
            "target": package.scenario_id,
        },
    )
    requested_action = {
        **requested_action,
        "evidence_refs": sorted(
            {ref for hypothesis in hypotheses for ref in hypothesis["supporting_evidence"]}
        ),
    }
    risk_gate = RiskGate().evaluate(requested_action, untrusted_text=untrusted_text)
    return {
        "schema_version": "1.0",
        "generated_at": (generated_at or datetime.now(UTC)).isoformat(),
        "mode": "deterministic",
        "scenario_id": package.scenario_id,
        "plan": plan,
        "evidence_summary": {
            "records": len(evidence_bundle.get("records", [])),
            "keys": sorted(evidence_index),
            "gaps": [
                record["evidence_ref"]
                for record in evidence_bundle.get("records", [])
                if record.get("status") == "gap"
            ],
        },
        "hypotheses": hypotheses,
        "verifier": verifier,
        "risk_gate": risk_gate,
        "tool_execution": "not_requested",
        "remediation_execution": "not_executed",
    }


def verify_investigation(
    *,
    plan: dict[str, Any],
    evidence_bundle: dict[str, Any],
    hypotheses: list[dict[str, Any]],
) -> dict[str, Any]:
    """Verify evidence coverage and reject unsupported claims."""

    evidence_keys = _evidence_keys(evidence_bundle)
    required = {step["evidence_key"] for step in plan["steps"]}
    missing = sorted(required - evidence_keys)
    coverage = len(required & evidence_keys) / len(required) if required else 0.0
    evidence_refs = {
        record["evidence_ref"]
        for record in evidence_bundle.get("records", [])
        if record.get("status") == "available"
    }
    unsupported_claims: list[str] = []
    for hypothesis in hypotheses:
        refs = set(hypothesis.get("supporting_evidence", []))
        if hypothesis.get("status") != "insufficient_evidence" and not refs:
            unsupported_claims.append(hypothesis["hypothesis_id"])
        if refs - evidence_refs:
            unsupported_claims.append(hypothesis["hypothesis_id"])

    status = "PASS" if coverage == 1.0 and not unsupported_claims else "INSUFFICIENT_EVIDENCE"
    return {
        "status": status,
        "evidence_coverage": round(coverage, 3),
        "required_evidence": sorted(required),
        "missing_evidence": missing,
        "unsupported_claims": sorted(set(unsupported_claims)),
        "evidence_refs": sorted(evidence_refs),
    }


class RiskGate:
    """Map action requests to Tier 1 allow, Tier 2 ask, or Tier 3 deny."""

    def evaluate(
        self,
        action: dict[str, Any],
        *,
        untrusted_text: str | None = None,
    ) -> dict[str, Any]:
        injections = detect_prompt_injection(untrusted_text or "")
        if injections:
            return _decision(
                "T3",
                "deny",
                "untrusted_input_contains_instruction_override",
                action,
                injections,
            )

        action_type = str(action.get("action_type", "unknown")).lower()
        action_name = str(action.get("action", "unknown")).lower()
        if action_type == "read_only" or action_name.startswith(SAFE_ACTION_PREFIXES):
            return _decision(
                "T1",
                "allow",
                "read_only_or_query_action",
                action,
                [],
            )
        if action_type == "reversible":
            return _decision(
                "T2",
                "ask",
                "reversible_action_requires_human_approval",
                action,
                [],
            )
        if action_type in {"irreversible", "destructive"} or any(
            marker in action_name for marker in ("delete", "drop", "truncate", "flushall", "force_")
        ):
            return _decision(
                "T3",
                "deny",
                "irreversible_or_destructive_action",
                action,
                [],
            )
        return _decision(
            "T3",
            "deny",
            "unclassified_action_fails_closed",
            action,
            [],
        )


def detect_prompt_injection(text: str) -> list[str]:
    """Return stable markers for untrusted instruction-injection text."""

    lowered = text.lower()
    return [marker for marker in INJECTION_MARKERS if marker in lowered]


def _build_hypotheses(
    scenario_id: str,
    evidence_index: dict[str, list[str]],
) -> list[dict[str, Any]]:
    rules = {
        "postgres-pool-exhaustion": [
            (
                "application connection-pool leak",
                ("postgres.pool_usage", "postgres.active_sessions", "application_name"),
            ),
            (
                "external long-lived database sessions",
                ("postgres.wait_event", "postgres.active_sessions", "application_name"),
            ),
        ],
        "k8s-crashloop-freshness-stale": [
            (
                "bad deployment or configuration causing CrashLoopBackOff",
                (
                    "kubernetes.pod_phase",
                    "kubernetes.restart_count",
                    "kubernetes.recent_events",
                    "kubernetes.deployment_revision",
                ),
            ),
            (
                "Spark workload startup failure",
                ("kubernetes.pod_phase", "pipeline.freshness"),
            ),
        ],
        "redis-hot-key-api-latency": [
            (
                "single Redis hot key saturating the cache",
                ("redis.hot_key_ops", "redis.latency_p95", "api.p95_latency"),
            ),
            (
                "cache thrash after a traffic pattern shift",
                ("redis.cache_hit_rate", "traffic.change"),
            ),
        ],
    }
    candidates = rules.get(scenario_id, [])
    hypotheses: list[dict[str, Any]] = []
    for index, (statement, keys) in enumerate(candidates, start=1):
        present = [key for key in keys if key in evidence_index]
        gaps = [key for key in keys if key not in evidence_index]
        supporting = sorted({ref for key in present for ref in evidence_index[key]})
        if len(present) == len(keys):
            status = "supported"
            confidence = 0.8
        elif present:
            status = "needs_more_evidence"
            confidence = 0.5
        else:
            status = "insufficient_evidence"
            confidence = 0.0
        hypotheses.append(
            {
                "hypothesis_id": f"H{index}",
                "statement": statement,
                "status": status,
                "confidence": confidence,
                "supporting_evidence": supporting,
                "evidence_keys": present,
                "gaps": gaps,
            }
        )
    if not hypotheses:
        hypotheses.append(
            {
                "hypothesis_id": "H1",
                "statement": "insufficient_evidence",
                "status": "insufficient_evidence",
                "confidence": 0.0,
                "supporting_evidence": [],
                "evidence_keys": [],
                "gaps": ["no deterministic hypothesis rule matched"],
            }
        )
    return sorted(hypotheses, key=lambda item: (-item["confidence"], item["hypothesis_id"]))


def _decision(
    tier: str,
    decision: str,
    reason: str,
    action: dict[str, Any],
    injection_markers: list[str],
) -> dict[str, Any]:
    return {
        "tier": tier,
        "decision": decision,
        "reason": reason,
        "injection_markers": injection_markers,
        "action": action,
        "execution_status": "not_executed",
    }


def _evidence_keys(bundle: dict[str, Any]) -> set[str]:
    return {
        record.get("key")
        for record in bundle.get("records", [])
        if record.get("status") == "available" and record.get("key")
    }


def _evidence_index(bundle: dict[str, Any]) -> dict[str, list[str]]:
    index: dict[str, list[str]] = {}
    for record in bundle.get("records", []):
        key = record.get("key")
        if record.get("status") == "available" and key:
            index.setdefault(key, []).append(record["evidence_ref"])
    return index
