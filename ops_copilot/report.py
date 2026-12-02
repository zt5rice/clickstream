"""Render a concise Markdown report from a health snapshot."""

from __future__ import annotations

from collections import Counter
from typing import Any

STATUS_RANK = {
    "HEALTHY": 1,
    "DEGRADED": 2,
    "STALE": 3,
    "UNKNOWN": 4,
    "FAILED": 5,
}


def overall_status(snapshot: dict[str, Any]) -> str:
    return max(
        (record["status"] for record in snapshot["checks"]),
        key=lambda status: STATUS_RANK[status],
        default="UNKNOWN",
    )


def summary(snapshot: dict[str, Any]) -> dict[str, Any]:
    counts = Counter(record["status"] for record in snapshot["checks"])
    return {
        "overall": overall_status(snapshot),
        "assets": len({record["asset_id"] for record in snapshot["checks"]}),
        "checks": len(snapshot["checks"]),
        "status_counts": dict(sorted(counts.items())),
    }


def render_markdown_report(
    snapshot: dict[str, Any],
    registry: dict[str, Any],
) -> str:
    status_by_asset: dict[str, list[str]] = {}
    for record in snapshot["checks"]:
        status_by_asset.setdefault(record["asset_id"], []).append(record["status"])

    lines = [
        "# Clickstream Asset Health",
        "",
        f"- Generated: `{snapshot['generated_at']}`",
        f"- Snapshot: `{snapshot['snapshot_id']}`",
        f"- Registry version: `{snapshot['registry_version']}`",
        f"- Overall: **{overall_status(snapshot)}**",
        "",
        "## Asset summary",
        "",
        "| Asset | Layer | Status | Upstream | Downstream |",
        "|---|---|---|---|---|",
    ]
    for asset in registry["assets"]:
        statuses = status_by_asset.get(asset["asset_id"], ["UNKNOWN"])
        asset_status = max(statuses, key=lambda status: STATUS_RANK[status])
        lines.append(
            "| "
            f"`{asset['asset_id']}` | {asset['layer']} | **{asset_status}** | "
            f"{', '.join(asset['upstream']) or '—'} | "
            f"{', '.join(asset['downstream']) or '—'} |"
        )

    lines.extend(
        [
            "",
            "## Check details",
            "",
            "| Asset | Check | Status | Value | Contract | Source | Evidence | Reason |",
            "|---|---|---|---|---|---|---|---|",
        ]
    )
    for record in snapshot["checks"]:
        threshold = record["threshold"]
        reason = record.get("status_reason", "")
        lines.append(
            "| "
            f"`{record['asset_id']}` | `{record['check_id']}` | "
            f"**{record['status']}** | {_value(record['value'])} {record['unit']} | "
            f"{threshold['operator']} {threshold['value']} | {record['source']} | "
            f"{record['evidence_ref']} | {reason.replace('|', '/')} |"
        )

    lines.extend(["", "## Lineage", "", "```text"])
    for asset in registry["assets"]:
        if not asset["upstream"]:
            lines.append(f"{asset['asset_id']} -> {', '.join(asset['downstream']) or 'sink'}")
    lines.extend(["```", ""])
    return "\n".join(lines)


def _value(value: Any) -> str:
    if value is None:
        return "—"
    if isinstance(value, float):
        return f"{value:.3f}"
    return str(value)
