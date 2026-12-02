"""CLI for deterministic health/alert to incident correlation."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

from ops_copilot.contracts import DEFAULT_REGISTRY_PATH, load_json, load_registry
from ops_copilot.signals import (
    correlate_signals,
    health_signals_from_snapshot,
    load_alert_input,
    render_incident_report,
)

DEFAULT_ALERTS = Path("ops_copilot/examples/alerts.alert-storm.json")
DEFAULT_OUTPUT = Path("ops_copilot/data/incidents.json")
DEFAULT_REPORT = Path("ops_copilot/data/incident-report.md")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Correlate clickstream signals into incidents.")
    parser.add_argument("--registry", type=Path, default=DEFAULT_REGISTRY_PATH)
    parser.add_argument("--health-snapshot", type=Path)
    parser.add_argument("--alerts", type=Path, default=DEFAULT_ALERTS)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    parser.add_argument("--window-seconds", type=int, default=300)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    registry = load_registry(args.registry)
    signals = load_alert_input(load_json(args.alerts), registry)
    snapshot_id = None
    if args.health_snapshot:
        snapshot = load_json(args.health_snapshot)
        signals.extend(health_signals_from_snapshot(snapshot, registry))
        snapshot_id = snapshot["snapshot_id"]

    bundle = correlate_signals(
        registry,
        signals,
        source_snapshot_id=snapshot_id,
        correlation_window_seconds=args.window_seconds,
        generated_at=datetime.now(UTC),
    )
    report = render_incident_report(bundle)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(bundle, indent=2) + "\n", encoding="utf-8")
    args.report.write_text(report, encoding="utf-8")
    print(json.dumps(bundle["summary"], indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
