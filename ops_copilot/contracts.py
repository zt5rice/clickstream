"""Validation for the M6 asset registry and health snapshot contracts.

This module intentionally uses only the Python standard library. The JSON Schema
files in ``ops_copilot/data/schemas`` document the wire format for consumers,
including the future Go CLI. This module enforces cross-record invariants that
JSON Schema alone cannot express, such as unique IDs, reciprocal lineage, and
dependency-cycle detection.
"""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Any

CONTRACT_VERSION = "1.0"

ASSET_TYPES = frozenset({"service", "stream", "job", "table", "table_group"})
ASSET_LAYERS = frozenset({"raw", "processing", "curated", "olap", "mart", "serving"})
CHECK_KINDS = frozenset(
    {
        "availability",
        "depth",
        "error_rate",
        "freshness",
        "latency",
        "quality",
        "schema",
        "volume",
    }
)
CHECK_SOURCES = frozenset(
    {
        "api",
        "clickhouse",
        "dbt",
        "kafka",
        "kubernetes",
        "logs",
        "postgres",
        "prometheus",
        "soda",
    }
)
SEVERITIES = frozenset({"info", "warning", "critical"})
HEALTH_STATUSES = frozenset({"HEALTHY", "DEGRADED", "STALE", "FAILED", "UNKNOWN"})
THRESHOLD_OPERATORS = frozenset({"eq", "ne", "lt", "lte", "gt", "gte"})

PACKAGE_ROOT = Path(__file__).resolve().parent
DEFAULT_REGISTRY_PATH = PACKAGE_ROOT / "registry" / "asset_registry.json"
DEFAULT_SNAPSHOT_PATH = PACKAGE_ROOT / "examples" / "health_snapshot.example.json"
ASSET_SCHEMA_PATH = PACKAGE_ROOT / "schemas" / "asset-registry.schema.json"
SNAPSHOT_SCHEMA_PATH = PACKAGE_ROOT / "schemas" / "health-snapshot.schema.json"


class ContractError(ValueError):
    """Raised when a registry or health snapshot violates its contract."""


def load_json(path: str | Path) -> dict[str, Any]:
    """Load a JSON object from disk and return it as a dictionary."""

    document = json.loads(Path(path).read_text(encoding="utf-8"))
    if not isinstance(document, dict):
        raise ContractError(f"{path}: top-level JSON value must be an object")
    return document


def load_registry(path: str | Path = DEFAULT_REGISTRY_PATH) -> dict[str, Any]:
    """Load and validate an asset registry."""

    registry = load_json(path)
    validate_registry(registry)
    return registry


def validate_registry(document: dict[str, Any]) -> None:
    """Validate an asset registry and raise ``ContractError`` on failure."""

    errors: list[str] = []
    _require_exact_string(document, "schema_version", CONTRACT_VERSION, "registry", errors)
    _require_non_empty_string(document, "registry_version", "registry", errors)
    _require_non_empty_string(document, "project", "registry", errors)

    assets = document.get("assets")
    if not isinstance(assets, list) or not assets:
        errors.append("registry.assets: must be a non-empty list")
        _raise_errors(errors)

    asset_by_id: dict[str, dict[str, Any]] = {}
    check_by_id: dict[str, dict[str, Any]] = {}

    for index, asset in enumerate(assets):
        path = f"registry.assets[{index}]"
        if not isinstance(asset, dict):
            errors.append(f"{path}: must be an object")
            continue

        asset_id = _require_non_empty_string(asset, "asset_id", path, errors)
        _require_non_empty_string(asset, "display_name", path, errors)
        _require_non_empty_string(asset, "owner", path, errors)
        _require_non_empty_string(asset, "description", path, errors)
        _require_enum(asset, "asset_type", ASSET_TYPES, path, errors)
        _require_enum(asset, "layer", ASSET_LAYERS, path, errors)

        for field in ("upstream", "downstream"):
            value = asset.get(field)
            if not isinstance(value, list) or not all(
                isinstance(item, str) and item.strip() for item in value
            ):
                errors.append(f"{path}.{field}: must be a list of non-empty asset IDs")

        if asset_id:
            if asset_id in asset_by_id:
                errors.append(f"{path}.asset_id: duplicate asset ID {asset_id!r}")
            else:
                asset_by_id[asset_id] = asset

        checks = asset.get("checks")
        if not isinstance(checks, list) or not checks:
            errors.append(f"{path}.checks: must be a non-empty list")
            continue

        for check_index, check in enumerate(checks):
            check_path = f"{path}.checks[{check_index}]"
            if not isinstance(check, dict):
                errors.append(f"{check_path}: must be an object")
                continue

            check_id = _validate_check(check, check_path, errors)
            if check_id:
                if check_id in check_by_id:
                    errors.append(f"{check_path}.check_id: duplicate check ID {check_id!r}")
                else:
                    check_by_id[check_id] = check

    if errors:
        _raise_errors(errors)

    _validate_lineage(asset_by_id, errors)
    _detect_lineage_cycles(asset_by_id, errors)
    _raise_errors(errors)


def validate_health_snapshot(
    document: dict[str, Any],
    registry: dict[str, Any] | None = None,
) -> None:
    """Validate a health snapshot against its registry and contract."""

    registry_document = registry if registry is not None else load_registry()
    validate_registry(registry_document)

    errors: list[str] = []
    _require_exact_string(document, "schema_version", CONTRACT_VERSION, "snapshot", errors)
    _require_non_empty_string(document, "snapshot_id", "snapshot", errors)
    _require_timestamp(document, "generated_at", "snapshot", errors)
    registry_version = _require_non_empty_string(document, "registry_version", "snapshot", errors)
    if registry_version != registry_document.get("registry_version"):
        errors.append(
            "snapshot.registry_version: "
            f"{registry_version!r} does not match registry "
            f"{registry_document.get('registry_version')!r}"
        )

    checks = document.get("checks")
    if not isinstance(checks, list) or not checks:
        errors.append("snapshot.checks: must be a non-empty list")
        _raise_errors(errors)

    registry_checks: dict[tuple[str, str], dict[str, Any]] = {}
    for asset in registry_document["assets"]:
        for check in asset["checks"]:
            registry_checks[(asset["asset_id"], check["check_id"])] = check

    evidence_refs: set[str] = set()
    for index, record in enumerate(checks):
        path = f"snapshot.checks[{index}]"
        if not isinstance(record, dict):
            errors.append(f"{path}: must be an object")
            continue

        asset_id = _require_non_empty_string(record, "asset_id", path, errors)
        check_id = _require_non_empty_string(record, "check_id", path, errors)
        status = _require_enum(record, "status", HEALTH_STATUSES, path, errors)
        evidence_ref = _require_non_empty_string(record, "evidence_ref", path, errors)
        _require_timestamp(record, "observed_at", path, errors)

        if evidence_ref:
            if evidence_ref in evidence_refs:
                errors.append(f"{path}.evidence_ref: duplicate evidence reference")
            evidence_refs.add(evidence_ref)

        if status and status != "HEALTHY":
            _require_non_empty_string(record, "status_reason", path, errors)

        if status != "UNKNOWN" and record.get("value") is None:
            errors.append(f"{path}.value: null is only allowed for UNKNOWN status")

        if status == "UNKNOWN" and record.get("value") is not None:
            errors.append(f"{path}.value: UNKNOWN status must not contain a measured value")

        threshold = record.get("threshold")
        if not isinstance(threshold, dict):
            errors.append(f"{path}.threshold: must be an object")

        registry_check = registry_checks.get((asset_id, check_id))
        if registry_check is None:
            errors.append(f"{path}: unknown asset/check pair {asset_id!r}/{check_id!r}")
            continue

        for field in ("kind", "source", "unit"):
            if record.get(field) != registry_check.get(field):
                errors.append(
                    f"{path}.{field}: {record.get(field)!r} does not match registry "
                    f"{registry_check.get(field)!r}"
                )
        if threshold != registry_check.get("threshold"):
            errors.append(f"{path}.threshold: does not match the registered threshold")

    _raise_errors(errors)


def contract_summary(registry: dict[str, Any]) -> dict[str, int]:
    """Return a small machine-readable summary for CLI output."""

    return {
        "assets": len(registry["assets"]),
        "checks": sum(len(asset["checks"]) for asset in registry["assets"]),
    }


def _validate_check(check: dict[str, Any], path: str, errors: list[str]) -> str | None:
    check_id = _require_non_empty_string(check, "check_id", path, errors)
    _require_non_empty_string(check, "description", path, errors)
    _require_enum(check, "kind", CHECK_KINDS, path, errors)
    _require_enum(check, "source", CHECK_SOURCES, path, errors)
    _require_enum(check, "severity", SEVERITIES, path, errors)
    _require_non_empty_string(check, "unit", path, errors)
    query_ref = check.get("query_ref")
    if query_ref is not None and (not isinstance(query_ref, str) or not query_ref.strip()):
        errors.append(f"{path}.query_ref: must be a non-empty string when present")

    threshold = check.get("threshold")
    if not isinstance(threshold, dict):
        errors.append(f"{path}.threshold: must be an object")
        return check_id

    operator = _require_enum(
        threshold,
        "operator",
        THRESHOLD_OPERATORS,
        f"{path}.threshold",
        errors,
    )
    value = threshold.get("value")
    if value is None or isinstance(value, (dict, list)):
        errors.append(f"{path}.threshold.value: must be a scalar")
    if operator in {"lt", "lte", "gt", "gte"} and not _is_number(value):
        errors.append(f"{path}.threshold.value: numeric threshold required for {operator!r}")
    return check_id


def _validate_lineage(asset_by_id: dict[str, dict[str, Any]], errors: list[str]) -> None:
    for asset_id, asset in asset_by_id.items():
        for downstream_id in asset["downstream"]:
            downstream = asset_by_id.get(downstream_id)
            if downstream is None:
                errors.append(f"asset {asset_id!r}.downstream: unknown asset {downstream_id!r}")
            elif asset_id not in downstream["upstream"]:
                errors.append(
                    f"lineage: {asset_id!r} -> {downstream_id!r} is missing from "
                    f"{downstream_id!r}.upstream"
                )
        for upstream_id in asset["upstream"]:
            upstream = asset_by_id.get(upstream_id)
            if upstream is None:
                errors.append(f"asset {asset_id!r}.upstream: unknown asset {upstream_id!r}")
            elif asset_id not in upstream["downstream"]:
                errors.append(
                    f"lineage: {upstream_id!r} -> {asset_id!r} is missing from "
                    f"{upstream_id!r}.downstream"
                )


def _detect_lineage_cycles(asset_by_id: dict[str, dict[str, Any]], errors: list[str]) -> None:
    state: dict[str, int] = {}

    def visit(asset_id: str, trail: list[str]) -> None:
        current_state = state.get(asset_id, 0)
        if current_state == 2:
            return
        if current_state == 1:
            cycle = " -> ".join([*trail, asset_id])
            errors.append(f"lineage: dependency cycle detected: {cycle}")
            return
        state[asset_id] = 1
        for downstream_id in asset_by_id[asset_id]["downstream"]:
            if downstream_id in asset_by_id:
                visit(downstream_id, [*trail, asset_id])
        state[asset_id] = 2

    for asset_id in asset_by_id:
        visit(asset_id, [])


def _require_non_empty_string(
    document: dict[str, Any],
    field: str,
    path: str,
    errors: list[str],
) -> str | None:
    value = document.get(field)
    if not isinstance(value, str) or not value.strip():
        errors.append(f"{path}.{field}: must be a non-empty string")
        return None
    return value


def _require_exact_string(
    document: dict[str, Any],
    field: str,
    expected: str,
    path: str,
    errors: list[str],
) -> None:
    value = _require_non_empty_string(document, field, path, errors)
    if value and value != expected:
        errors.append(f"{path}.{field}: expected {expected!r}, got {value!r}")


def _require_enum(
    document: dict[str, Any],
    field: str,
    allowed: frozenset[str],
    path: str,
    errors: list[str],
) -> str | None:
    value = document.get(field)
    if not isinstance(value, str) or value not in allowed:
        errors.append(f"{path}.{field}: must be one of {sorted(allowed)}")
        return None
    return value


def _require_timestamp(
    document: dict[str, Any],
    field: str,
    path: str,
    errors: list[str],
) -> None:
    value = _require_non_empty_string(document, field, path, errors)
    if not value:
        return
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        errors.append(f"{path}.{field}: must be an ISO-8601 timestamp")
        return
    if parsed.tzinfo is None:
        errors.append(f"{path}.{field}: timestamp must include a timezone")


def _is_number(value: Any) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool)


def _raise_errors(errors: list[str]) -> None:
    if errors:
        raise ContractError("\n".join(errors))
