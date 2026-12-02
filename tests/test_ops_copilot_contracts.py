from __future__ import annotations

import copy
import json
import subprocess
import sys
from pathlib import Path

import pytest

from ops_copilot.contracts import (
    ASSET_SCHEMA_PATH,
    DEFAULT_REGISTRY_PATH,
    DEFAULT_SNAPSHOT_PATH,
    SNAPSHOT_SCHEMA_PATH,
    ContractError,
    contract_summary,
    load_json,
    load_registry,
    validate_health_snapshot,
    validate_registry,
)


def test_registry_contains_expected_clickstream_assets() -> None:
    registry = load_registry()
    asset_ids = {asset["asset_id"] for asset in registry["assets"]}

    assert asset_ids == {
        "producer",
        "clicks.raw",
        "clicks.dlq",
        "spark.streaming",
        "curated.page_views_1m",
        "curated.campaign_stats_1m",
        "olap.clicks",
        "olap.page_views_1m",
        "dbt.daily_marts",
        "api",
    }
    assert contract_summary(registry) == {"assets": 10, "checks": 24}


def test_json_schema_files_are_valid_json() -> None:
    for path in (ASSET_SCHEMA_PATH, SNAPSHOT_SCHEMA_PATH):
        document = json.loads(path.read_text(encoding="utf-8"))
        assert document["$schema"].startswith("https://json-schema.org/")


def test_example_snapshot_is_valid() -> None:
    registry = load_registry()
    snapshot = load_json(DEFAULT_SNAPSHOT_PATH)

    validate_health_snapshot(snapshot, registry)

    assert {record["status"] for record in snapshot["checks"]} == {
        "HEALTHY",
        "UNKNOWN",
        "DEGRADED",
    }


def test_duplicate_asset_id_is_rejected() -> None:
    registry = copy.deepcopy(load_registry())
    registry["assets"][1]["asset_id"] = registry["assets"][0]["asset_id"]

    with pytest.raises(ContractError, match="duplicate asset ID"):
        validate_registry(registry)


def test_unknown_lineage_reference_is_rejected() -> None:
    registry = copy.deepcopy(load_registry())
    registry["assets"][0]["downstream"].append("missing.asset")

    with pytest.raises(ContractError, match="unknown asset"):
        validate_registry(registry)


def test_non_reciprocal_lineage_is_rejected() -> None:
    registry = copy.deepcopy(load_registry())
    registry["assets"][0]["downstream"].append("api")

    with pytest.raises(ContractError, match="missing from 'api'.upstream"):
        validate_registry(registry)


def test_lineage_cycle_is_rejected() -> None:
    registry = copy.deepcopy(load_registry())
    api = next(asset for asset in registry["assets"] if asset["asset_id"] == "api")
    producer = next(asset for asset in registry["assets"] if asset["asset_id"] == "producer")
    api["downstream"].append("producer")
    producer["upstream"].append("api")

    with pytest.raises(ContractError, match="dependency cycle"):
        validate_registry(registry)


def test_snapshot_rejects_unregistered_check() -> None:
    registry = load_registry()
    snapshot = load_json(DEFAULT_SNAPSHOT_PATH)
    snapshot["checks"][0]["check_id"] = "producer.missing"

    with pytest.raises(ContractError, match="unknown asset/check pair"):
        validate_health_snapshot(snapshot, registry)


def test_snapshot_rejects_healthy_record_without_value() -> None:
    registry = load_registry()
    snapshot = load_json(DEFAULT_SNAPSHOT_PATH)
    snapshot["checks"][0]["value"] = None

    with pytest.raises(ContractError, match="null is only allowed for UNKNOWN"):
        validate_health_snapshot(snapshot, registry)


def test_snapshot_requires_reason_for_non_healthy_status() -> None:
    registry = load_registry()
    snapshot = load_json(DEFAULT_SNAPSHOT_PATH)
    snapshot["checks"][2].pop("status_reason")

    with pytest.raises(ContractError, match="status_reason"):
        validate_health_snapshot(snapshot, registry)


def test_snapshot_requires_registry_version_match() -> None:
    registry = load_registry()
    snapshot = load_json(DEFAULT_SNAPSHOT_PATH)
    snapshot["registry_version"] = "older"

    with pytest.raises(ContractError, match="does not match registry"):
        validate_health_snapshot(snapshot, registry)


def test_cli_validates_default_and_example_contracts() -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "ops_copilot",
            "--registry",
            str(DEFAULT_REGISTRY_PATH),
            "--snapshot",
            str(DEFAULT_SNAPSHOT_PATH),
        ],
        check=False,
        capture_output=True,
        text=True,
        cwd=Path(__file__).resolve().parents[1],
    )

    assert result.returncode == 0, result.stderr
    payload = json.loads(result.stdout)
    assert payload == {"assets": 10, "checks": 24, "ok": True, "snapshot_checks": 3}
