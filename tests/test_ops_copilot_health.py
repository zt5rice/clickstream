from __future__ import annotations

import json
import subprocess
import sys
from datetime import UTC, datetime
from pathlib import Path

from ops_copilot.contracts import load_registry, validate_health_snapshot
from ops_copilot.health import (
    FixtureSource,
    LiveSource,
    SourceError,
    collect_health,
    evaluate_status,
)
from ops_copilot.report import overall_status, render_markdown_report


class FailingSource:
    def collect(self, asset_id: str, check: dict) -> float:
        raise SourceError(f"{asset_id}/{check['check_id']} unavailable")


class StubLiveSource(LiveSource):
    def __init__(self, payload: dict) -> None:
        super().__init__()
        self.payload = payload

    def _get_json(self, url: str) -> dict:
        del url
        return self.payload


def test_fixture_collection_is_healthy_and_contract_valid() -> None:
    registry = load_registry()
    snapshot = collect_health(
        registry,
        FixtureSource(),
        collected_at=datetime(2026, 12, 2, 12, 0, tzinfo=UTC),
    )

    assert len(snapshot["checks"]) == 24
    assert {record["status"] for record in snapshot["checks"]} == {"HEALTHY"}
    assert overall_status(snapshot) == "HEALTHY"
    validate_health_snapshot(snapshot, registry)


def test_source_failure_becomes_unknown_not_healthy() -> None:
    snapshot = collect_health(
        load_registry(),
        FailingSource(),
        collected_at=datetime(2026, 12, 2, 12, 0, tzinfo=UTC),
    )

    assert {record["status"] for record in snapshot["checks"]} == {"UNKNOWN"}
    assert all(record["value"] is None for record in snapshot["checks"])
    assert all("SourceError:" in record["status_reason"] for record in snapshot["checks"])


def test_status_mapping_distinguishes_stale_degraded_and_failed() -> None:
    threshold = {"operator": "lte", "value": 180}
    assert evaluate_status("freshness", "critical", 181, threshold) == "STALE"
    assert evaluate_status("latency", "warning", 2, {"operator": "lte", "value": 1}) == ("DEGRADED")
    assert evaluate_status("error_rate", "critical", 0.02, {"operator": "lte", "value": 0.01}) == (
        "FAILED"
    )


def test_api_ready_ignores_string_status_and_requires_booleans() -> None:
    healthy = StubLiveSource(
        {"status": "ready", "postgres": True, "clickhouse": True, "kafka": True}
    )
    unhealthy = StubLiveSource({"status": "degraded", "postgres": True, "kafka": False})

    assert healthy._api_ready() is True
    assert unhealthy._api_ready() is False


def test_prometheus_value_parses_scalar_payload() -> None:
    source = StubLiveSource(
        {
            "status": "success",
            "data": {"result": [{"value": [1760000000, "42.5"]}]},
        }
    )

    assert source._prometheus_value({"query_ref": "up", "kind": "volume"}) == 42.5


def test_report_contains_asset_and_check_sections() -> None:
    registry = load_registry()
    snapshot = collect_health(
        registry,
        FixtureSource(),
        collected_at=datetime(2026, 12, 2, 12, 0, tzinfo=UTC),
    )

    report = render_markdown_report(snapshot, registry)

    assert "# Clickstream Asset Health" in report
    assert "| `api` | serving | **HEALTHY**" in report
    assert "`spark.streaming.freshness`" in report
    assert "E24" in report


def test_freshness_alert_replaces_invalid_consumer_lag_alert() -> None:
    alerts = Path("monitoring/alerts.yml").read_text(encoding="utf-8")

    assert "KafkaConsumerLagHigh" not in alerts
    assert "PipelineFreshnessStale" in alerts
    assert "pipeline_freshness_seconds > 180" in alerts


def test_collect_cli_writes_json_and_markdown(tmp_path: Path) -> None:
    output = tmp_path / "health.json"
    report = tmp_path / "health.md"
    result = subprocess.run(
        [
            sys.executable,
            "-m",
            "ops_copilot.collect",
            "--mode",
            "fixture",
            "--output",
            str(output),
            "--report",
            str(report),
        ],
        check=False,
        capture_output=True,
        text=True,
        cwd=Path(__file__).resolve().parents[1],
    )

    assert result.returncode == 0, result.stderr
    assert json.loads(output.read_text(encoding="utf-8"))["schema_version"] == "1.0"
    assert report.read_text(encoding="utf-8").startswith("# Clickstream Asset Health")
    assert json.loads(result.stdout)["overall"] == "HEALTHY"
