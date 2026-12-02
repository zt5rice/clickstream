from __future__ import annotations

import copy
from datetime import UTC, datetime
from pathlib import Path

from ops_copilot.contracts import DEFAULT_SNAPSHOT_PATH, load_json, load_registry
from ops_copilot.health import SourceError, collect_health
from ops_copilot.signals import (
    correlate_signals,
    health_signals_from_snapshot,
    load_alert_input,
    render_incident_report,
    validate_incident_bundle,
)


class FailingSource:
    def collect(self, asset_id: str, check: dict) -> float:
        raise SourceError(f"{asset_id}/{check['check_id']} unavailable")


def test_nonhealthy_health_snapshot_produces_incident_from_lineage() -> None:
    registry = load_registry()
    snapshot = load_json(DEFAULT_SNAPSHOT_PATH)
    signals = health_signals_from_snapshot(snapshot, registry)
    bundle = correlate_signals(
        registry,
        signals,
        source_snapshot_id=snapshot["snapshot_id"],
        generated_at=datetime(2026, 12, 2, 12, 0, tzinfo=UTC),
    )

    assert len(signals) == 2
    assert len(bundle["incidents"]) == 1
    incident = bundle["incidents"][0]
    assert incident["primary_asset"] == "curated.page_views_1m"
    assert "api" in incident["affected_assets"]
    assert incident["signal_refs"] == [signal["signal_id"] for signal in signals]
    validate_incident_bundle(bundle, registry)


def test_alert_storm_groups_and_classifies_signals() -> None:
    registry = load_registry()
    alerts = load_json(Path("ops_copilot/examples/alerts.alert-storm.json"))
    signals = load_alert_input(alerts, registry)
    bundle = correlate_signals(
        registry,
        signals,
        correlation_window_seconds=300,
        generated_at=datetime(2026, 12, 2, 13, 5, tzinfo=UTC),
    )

    assert bundle["summary"]["raw_signals"] == 12
    assert bundle["summary"]["incidents"] == 2
    counts = bundle["summary"]["classifications"]
    assert counts["unique"] == 2
    assert counts["duplicate"] == 2
    assert counts["flapping_suppressed"] == 1
    assert counts["suppressed"] == 1
    assert counts["correlated"] == 6
    assert all(
        signal["incident_ref"] is not None
        for signal in bundle["signals"]
        if signal["classification"] not in {"suppressed", "flapping_suppressed"}
    )


def test_correlation_is_deterministic_and_preserves_all_refs() -> None:
    registry = load_registry()
    alerts = load_alert_input(
        load_json(Path("ops_copilot/examples/alerts.alert-storm.json")),
        registry,
    )
    first = correlate_signals(
        registry,
        copy.deepcopy(alerts),
        correlation_window_seconds=300,
        generated_at=datetime(2026, 12, 2, 13, 5, tzinfo=UTC),
    )
    second = correlate_signals(
        registry,
        copy.deepcopy(alerts),
        correlation_window_seconds=300,
        generated_at=datetime(2026, 12, 2, 13, 5, tzinfo=UTC),
    )

    assert first == second
    incident_signal_refs = {
        ref for incident in first["incidents"] for ref in incident["signal_refs"]
    }
    assert incident_signal_refs == {signal["signal_id"] for signal in first["signals"]}


def test_all_unknown_health_checks_collapse_to_one_lineage_incident() -> None:
    registry = load_registry()
    snapshot = collect_health(
        registry,
        FailingSource(),
        collected_at=datetime(2026, 12, 2, 12, 0, tzinfo=UTC),
    )
    bundle = correlate_signals(
        registry,
        health_signals_from_snapshot(snapshot, registry),
        source_snapshot_id=snapshot["snapshot_id"],
    )

    assert len(bundle["signals"]) == 24
    assert len(bundle["incidents"]) == 1
    assert bundle["incidents"][0]["primary_asset"] == "producer"


def test_report_contains_incident_and_classification_summary() -> None:
    registry = load_registry()
    alerts = load_alert_input(
        load_json(Path("ops_copilot/examples/alerts.alert-storm.json")),
        registry,
    )
    bundle = correlate_signals(
        registry,
        alerts,
        correlation_window_seconds=300,
        generated_at=datetime(2026, 12, 2, 13, 5, tzinfo=UTC),
    )

    report = render_incident_report(bundle)

    assert "# Clickstream Incident Correlation" in report
    assert "| duplicate | 2 |" in report
    assert "`spark.streaming`" in report
