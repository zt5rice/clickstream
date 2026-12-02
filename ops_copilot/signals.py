"""Deterministic signal normalization and lineage-based incident correlation."""

from __future__ import annotations

import hashlib
from collections import defaultdict
from datetime import UTC, datetime
from typing import Any

from ops_copilot.contracts import validate_health_snapshot

SEVERITY_RANK = {"info": 1, "warning": 2, "critical": 3}
CLASSIFICATIONS = (
    "unique",
    "duplicate",
    "correlated",
    "flapping_suppressed",
    "suppressed",
)


class SignalError(ValueError):
    """Raised when alert input violates the correlation contract."""


def load_alert_input(document: dict[str, Any], registry: dict[str, Any]) -> list[dict[str, Any]]:
    """Validate a raw alert document and normalize it to internal alert records."""

    errors: list[str] = []
    if document.get("schema_version") != "1.0":
        errors.append("alerts.schema_version: expected '1.0'")
    alerts = document.get("alerts")
    if not isinstance(alerts, list):
        errors.append("alerts.alerts: must be a list")
        _raise(errors)

    asset_ids = {asset["asset_id"] for asset in registry["assets"]}
    alert_ids: set[str] = set()
    records: list[dict[str, Any]] = []
    for index, alert in enumerate(alerts):
        path = f"alerts[{index}]"
        if not isinstance(alert, dict):
            errors.append(f"{path}: must be an object")
            continue
        alert_id = _string(alert, "alert_id", path, errors)
        if alert_id:
            if alert_id in alert_ids:
                errors.append(f"{path}.alert_id: duplicate alert ID")
            alert_ids.add(alert_id)
        for field in ("name", "asset_id", "fingerprint", "severity"):
            _string(alert, field, path, errors)
        if alert.get("asset_id") not in asset_ids:
            errors.append(f"{path}.asset_id: unknown asset {alert.get('asset_id')!r}")
        if alert.get("severity") not in SEVERITY_RANK:
            errors.append(f"{path}.severity: must be info, warning, or critical")
        if alert.get("status", "firing") not in {"firing", "resolved"}:
            errors.append(f"{path}.status: must be firing or resolved")
        _parse_timestamp(alert.get("started_at"), f"{path}.started_at", errors)
        if "resolved_at" in alert:
            _parse_timestamp(alert["resolved_at"], f"{path}.resolved_at", errors)
        if "primary_asset_hint" in alert:
            hint = alert["primary_asset_hint"]
            if hint not in asset_ids:
                errors.append(f"{path}.primary_asset_hint: unknown asset {hint!r}")
        evidence_refs = alert.get("evidence_refs", [])
        if not isinstance(evidence_refs, list) or not all(
            isinstance(ref, str) and ref for ref in evidence_refs
        ):
            errors.append(f"{path}.evidence_refs: must be a list of strings")

    _raise(errors)
    for alert in alerts:
        records.append(
            {
                "signal_id": f"alert:{alert['alert_id']}",
                "signal_type": "alert",
                "name": alert["name"],
                "asset_id": alert["asset_id"],
                "fingerprint": alert["fingerprint"],
                "started_at": _iso_utc(alert["started_at"]),
                "status": alert.get("status", "firing"),
                "severity": alert["severity"],
                "summary": str(alert.get("summary", alert["name"])),
                "evidence_refs": list(alert.get("evidence_refs", [])),
                "primary_asset_hint": alert.get("primary_asset_hint"),
                "correlation_key": alert.get("correlation_key"),
                "flapping": bool(alert.get("flapping", False)),
                "suppressed": bool(alert.get("suppressed", False)),
            }
        )
    return records


def health_signals_from_snapshot(
    snapshot: dict[str, Any],
    registry: dict[str, Any],
) -> list[dict[str, Any]]:
    """Convert non-healthy snapshot records into correlation signals."""

    validate_health_snapshot(snapshot, registry)
    check_by_pair = {
        (asset["asset_id"], check["check_id"]): check
        for asset in registry["assets"]
        for check in asset["checks"]
    }
    signals: list[dict[str, Any]] = []
    for record in snapshot["checks"]:
        if record["status"] == "HEALTHY":
            continue
        check = check_by_pair[(record["asset_id"], record["check_id"])]
        signals.append(
            {
                "signal_id": f"health:{snapshot['snapshot_id']}:{record['evidence_ref']}",
                "signal_type": "health",
                "name": record["check_id"],
                "asset_id": record["asset_id"],
                "check_id": record["check_id"],
                "fingerprint": (
                    f"health:{record['asset_id']}:{record['check_id']}:{record['status']}"
                ),
                "started_at": _iso_utc(record["observed_at"]),
                "status": "firing",
                "severity": check["severity"],
                "summary": record.get("status_reason", check["description"]),
                "evidence_refs": [record["evidence_ref"]],
                "primary_asset_hint": None,
                "correlation_key": None,
                "flapping": False,
                "suppressed": False,
            }
        )
    return signals


def correlate_signals(
    registry: dict[str, Any],
    signals: list[dict[str, Any]],
    *,
    source_snapshot_id: str | None = None,
    correlation_window_seconds: int = 300,
    generated_at: datetime | None = None,
) -> dict[str, Any]:
    """Group signals into deterministic incidents and retain every raw reference."""

    if correlation_window_seconds <= 0:
        raise SignalError("correlation_window_seconds must be positive")
    ordered = sorted(signals, key=lambda signal: (signal["started_at"], signal["signal_id"]))
    if len({signal["signal_id"] for signal in ordered}) != len(ordered):
        raise SignalError("signal_id values must be unique")

    parent = list(range(len(ordered)))

    def find(index: int) -> int:
        while parent[index] != index:
            parent[index] = parent[parent[index]]
            index = parent[index]
        return index

    def union(left: int, right: int) -> None:
        left_root = find(left)
        right_root = find(right)
        if left_root != right_root:
            parent[right_root] = left_root

    for left_index, left in enumerate(ordered):
        left_time = _as_datetime(left["started_at"])
        for right_index in range(left_index + 1, len(ordered)):
            right = ordered[right_index]
            right_time = _as_datetime(right["started_at"])
            if (right_time - left_time).total_seconds() > correlation_window_seconds:
                break
            if _signals_related(left, right, registry):
                union(left_index, right_index)

    grouped: dict[int, list[dict[str, Any]]] = defaultdict(list)
    for index, signal in enumerate(ordered):
        grouped[find(index)].append(signal)

    incidents: list[dict[str, Any]] = []
    for group in grouped.values():
        incident = _build_incident(
            group,
            registry,
            correlation_window_seconds,
        )
        if incident is not None:
            incidents.append(incident)

    incidents.sort(key=lambda incident: (incident["started_at"], incident["incident_id"]))
    incident_by_signal = {
        signal_ref: incident["incident_id"]
        for incident in incidents
        for signal_ref in incident["signal_refs"]
    }
    for signal in ordered:
        signal["classification"] = signal.get("classification", "unique")
        signal["incident_ref"] = incident_by_signal.get(signal["signal_id"])

    counts = {
        classification: sum(1 for signal in ordered if signal["classification"] == classification)
        for classification in CLASSIFICATIONS
    }
    bundle = {
        "schema_version": "1.0",
        "generated_at": (generated_at or datetime.now(UTC)).isoformat(),
        "correlation_window_seconds": correlation_window_seconds,
        "source_snapshot_id": source_snapshot_id,
        "signals": ordered,
        "incidents": incidents,
        "summary": {
            "raw_signals": len(ordered),
            "incidents": len(incidents),
            "classifications": counts,
            "suppressed_without_incident": sum(
                1
                for signal in ordered
                if signal["incident_ref"] is None
                and signal["classification"] in {"suppressed", "flapping_suppressed"}
            ),
        },
    }
    validate_incident_bundle(bundle, registry)
    return bundle


def validate_incident_bundle(bundle: dict[str, Any], registry: dict[str, Any]) -> None:
    """Validate cross-record incident correlation invariants."""

    errors: list[str] = []
    if bundle.get("schema_version") != "1.0":
        errors.append("bundle.schema_version: expected '1.0'")
    signals = bundle.get("signals")
    incidents = bundle.get("incidents")
    if not isinstance(signals, list):
        errors.append("bundle.signals: must be a list")
        _raise(errors)
    if not isinstance(incidents, list):
        errors.append("bundle.incidents: must be a list")
        _raise(errors)

    asset_ids = {asset["asset_id"] for asset in registry["assets"]}
    signal_ids = {signal.get("signal_id") for signal in signals}
    if len(signal_ids) != len(signals):
        errors.append("bundle.signals: signal_id values must be unique")
    incident_ids: set[str] = set()
    for index, signal in enumerate(signals):
        path = f"signals[{index}]"
        for field in ("signal_id", "signal_type", "name", "asset_id", "fingerprint"):
            if not isinstance(signal.get(field), str) or not signal[field]:
                errors.append(f"{path}.{field}: must be a non-empty string")
        if signal.get("asset_id") not in asset_ids:
            errors.append(f"{path}.asset_id: unknown asset")
        if signal.get("severity") not in SEVERITY_RANK:
            errors.append(f"{path}.severity: invalid severity")
        if signal.get("classification") not in CLASSIFICATIONS:
            errors.append(f"{path}.classification: invalid classification")
    for index, incident in enumerate(incidents):
        path = f"incidents[{index}]"
        incident_id = incident.get("incident_id")
        if not isinstance(incident_id, str) or not incident_id:
            errors.append(f"{path}.incident_id: required")
        elif incident_id in incident_ids:
            errors.append(f"{path}.incident_id: duplicate")
        else:
            incident_ids.add(incident_id)
        if incident.get("primary_asset") not in asset_ids:
            errors.append(f"{path}.primary_asset: unknown asset")
        affected = incident.get("affected_assets")
        if not isinstance(affected, list) or not affected:
            errors.append(f"{path}.affected_assets: must be non-empty")
        elif any(asset_id not in asset_ids for asset_id in affected):
            errors.append(f"{path}.affected_assets: contains unknown asset")
        refs = incident.get("signal_refs")
        if not isinstance(refs, list) or not refs:
            errors.append(f"{path}.signal_refs: must be non-empty")
        elif any(ref not in signal_ids for ref in refs):
            errors.append(f"{path}.signal_refs: references an unknown signal")
    _raise(errors)


def render_incident_report(bundle: dict[str, Any]) -> str:
    """Render a compact Markdown incident-correlation report."""

    summary = bundle["summary"]
    lines = [
        "# Clickstream Incident Correlation",
        "",
        f"- Generated: `{bundle['generated_at']}`",
        f"- Correlation window: {bundle['correlation_window_seconds']}s",
        f"- Raw signals: {summary['raw_signals']}",
        f"- Incidents: {summary['incidents']}",
        "",
        "## Classification",
        "",
        "| Classification | Count |",
        "|---|---:|",
    ]
    for name, count in summary["classifications"].items():
        lines.append(f"| {name} | {count} |")
    lines.extend(
        [
            "",
            "## Incidents",
            "",
            "| Incident | Severity | Primary asset | Affected assets | Signals |",
            "|---|---|---|---|---:|",
        ]
    )
    for incident in bundle["incidents"]:
        lines.append(
            "| "
            f"`{incident['incident_id']}` | {incident['severity']} | "
            f"`{incident['primary_asset']}` | {', '.join(incident['affected_assets'])} | "
            f"{len(incident['signal_refs'])} |"
        )
    return "\n".join(lines) + "\n"


def _build_incident(
    signals: list[dict[str, Any]],
    registry: dict[str, Any],
    correlation_window_seconds: int,
) -> dict[str, Any] | None:
    ordered = sorted(signals, key=lambda signal: (signal["started_at"], signal["signal_id"]))
    seen_fingerprints: set[str] = set()
    seen_active = False
    for signal in ordered:
        if signal["suppressed"]:
            signal["classification"] = "suppressed"
        elif signal["flapping"]:
            signal["classification"] = "flapping_suppressed"
        elif signal["fingerprint"] in seen_fingerprints:
            signal["classification"] = "duplicate"
        elif seen_active:
            signal["classification"] = "correlated"
        else:
            signal["classification"] = "unique"
        if not signal["suppressed"] and not signal["flapping"]:
            seen_fingerprints.add(signal["fingerprint"])
            seen_active = True

    active = [
        signal
        for signal in ordered
        if signal["classification"] not in {"suppressed", "flapping_suppressed"}
    ]
    if not active:
        return None

    primary_asset = _choose_primary_asset(active, registry)
    affected_assets = _downstream_closure(primary_asset, registry)
    severity = max(
        (signal["severity"] for signal in active),
        key=lambda item: SEVERITY_RANK[item],
    )
    signal_refs = [signal["signal_id"] for signal in ordered]
    count_signature = "\x1f".join([*sorted(signal_refs), f"window={correlation_window_seconds}"])
    incident_id = "INC-" + hashlib.sha256(count_signature.encode()).hexdigest()[:12].upper()
    reasons = _correlation_reasons(ordered, registry)
    return {
        "incident_id": incident_id,
        "title": f"{primary_asset} incident",
        "status": "OPEN",
        "severity": severity,
        "primary_asset": primary_asset,
        "signaled_assets": sorted({signal["asset_id"] for signal in ordered}),
        "affected_assets": affected_assets,
        "signal_refs": signal_refs,
        "correlation_reasons": reasons,
        "summary_counts": {
            classification: sum(
                1 for signal in ordered if signal["classification"] == classification
            )
            for classification in CLASSIFICATIONS
        },
        "started_at": ordered[0]["started_at"],
        "updated_at": ordered[-1]["started_at"],
    }


def _choose_primary_asset(
    signals: list[dict[str, Any]],
    registry: dict[str, Any],
) -> str:
    hinted = {
        signal["primary_asset_hint"] for signal in signals if signal.get("primary_asset_hint")
    }
    assets = sorted({signal["asset_id"] for signal in signals})
    if len(hinted) == 1 and next(iter(hinted)) in assets:
        return next(iter(hinted))
    roots = [
        asset for asset in assets if all(_is_ancestor(asset, other, registry) for other in assets)
    ]
    if roots:
        return min(roots)
    highest = sorted(
        signals,
        key=lambda signal: (
            -SEVERITY_RANK[signal["severity"]],
            signal["started_at"],
            signal["signal_id"],
        ),
    )[0]
    return highest["asset_id"]


def _downstream_closure(asset_id: str, registry: dict[str, Any]) -> list[str]:
    downstream = {asset["asset_id"]: asset["downstream"] for asset in registry["assets"]}
    result = {asset_id}
    queue = [asset_id]
    while queue:
        current = queue.pop(0)
        for child in downstream[current]:
            if child not in result:
                result.add(child)
                queue.append(child)
    return sorted(result)


def _signals_related(
    left: dict[str, Any],
    right: dict[str, Any],
    registry: dict[str, Any],
) -> bool:
    if left.get("correlation_key") and left.get("correlation_key") == right.get("correlation_key"):
        return True
    if left["fingerprint"] == right["fingerprint"]:
        return True
    return _is_ancestor(left["asset_id"], right["asset_id"], registry) or _is_ancestor(
        right["asset_id"], left["asset_id"], registry
    )


def _is_ancestor(ancestor: str, descendant: str, registry: dict[str, Any]) -> bool:
    if ancestor == descendant:
        return True
    downstream = {asset["asset_id"]: asset["downstream"] for asset in registry["assets"]}
    stack = [ancestor]
    while stack:
        current = stack.pop()
        for child in downstream[current]:
            if child == descendant:
                return True
            stack.append(child)
    return False


def _correlation_reasons(
    signals: list[dict[str, Any]],
    registry: dict[str, Any],
) -> list[str]:
    reasons: set[str] = set()
    if any(
        left["fingerprint"] == right["fingerprint"]
        for index, left in enumerate(signals)
        for right in signals[index + 1 :]
    ):
        reasons.add("shared_fingerprint")
    if any(
        left.get("correlation_key") == right.get("correlation_key") and left.get("correlation_key")
        for index, left in enumerate(signals)
        for right in signals[index + 1 :]
    ):
        reasons.add("shared_correlation_key")
    if any(
        left["asset_id"] != right["asset_id"]
        and (
            _is_ancestor(left["asset_id"], right["asset_id"], registry)
            or _is_ancestor(right["asset_id"], left["asset_id"], registry)
        )
        for index, left in enumerate(signals)
        for right in signals[index + 1 :]
    ):
        reasons.add("lineage_within_window")
    if len({signal["asset_id"] for signal in signals}) < len(signals):
        reasons.add("same_asset")
    return sorted(reasons)


def _parse_timestamp(value: Any, path: str, errors: list[str]) -> None:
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


def _iso_utc(value: str) -> str:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC).isoformat()


def _as_datetime(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def _string(
    document: dict[str, Any],
    field: str,
    path: str,
    errors: list[str],
) -> str | None:
    value = document.get(field)
    if not isinstance(value, str) or not value:
        errors.append(f"{path}.{field}: must be a non-empty string")
        return None
    return value


def _raise(errors: list[str]) -> None:
    if errors:
        raise SignalError("\n".join(errors))
