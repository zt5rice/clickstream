"""CLI for collecting and rendering clickstream asset health."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

from ops_copilot.contracts import DEFAULT_REGISTRY_PATH, load_registry
from ops_copilot.health import CollectorConfig, FixtureSource, LiveSource, collect_health
from ops_copilot.report import render_markdown_report, summary

DEFAULT_OUTPUT = Path("ops_copilot/data/health-snapshot.json")
DEFAULT_REPORT = Path("ops_copilot/data/health-report.md")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Collect clickstream asset health.")
    parser.add_argument("--mode", choices=("fixture", "live"), default="fixture")
    parser.add_argument("--registry", type=Path, default=DEFAULT_REGISTRY_PATH)
    parser.add_argument("--output", type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument("--report", type=Path, default=DEFAULT_REPORT)
    parser.add_argument("--allow-unhealthy", action="store_true")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    registry = load_registry(args.registry)
    source = FixtureSource() if args.mode == "fixture" else LiveSource(CollectorConfig.from_env())
    snapshot = collect_health(registry, source, collected_at=datetime.now(UTC))
    report = render_markdown_report(snapshot, registry)

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(snapshot, indent=2) + "\n", encoding="utf-8")
    args.report.write_text(report, encoding="utf-8")

    result = {
        "mode": args.mode,
        **summary(snapshot),
        "output": str(args.output),
        "report": str(args.report),
    }
    print(json.dumps(result, indent=2, sort_keys=True))
    if result["overall"] == "HEALTHY" or args.allow_unhealthy:
        return 0
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
