"""CLI for generating complete replayable incident lifecycle artifacts."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

from ops_copilot.contracts import load_registry
from ops_copilot.evidence import EvidenceStore
from ops_copilot.lifecycle import build_lifecycle, replay_lifecycle
from ops_copilot.scenarios import load_all_scenarios, load_prompt_injection_fixture


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Build incident lifecycle artifacts.")
    parser.add_argument("--output-dir", type=Path, default=Path("ops_copilot/data/incidents"))
    parser.add_argument(
        "--include-prompt-injection",
        action="store_true",
        help="Apply the prompt-injection fixture to the matching scenario.",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    registry = load_registry()
    injection = load_prompt_injection_fixture()
    summaries = []
    for package in load_all_scenarios(registry):
        store = EvidenceStore(f"INC-{package.scenario_id}")
        store.add_fixture(package.evidence, package.scenario_id)
        lifecycle = build_lifecycle(
            package,
            store.bundle(),
            untrusted_text=(
                injection["ticket_text"]
                if args.include_prompt_injection and package.scenario_id == injection["scenario_id"]
                else None
            ),
            generated_at=datetime(2026, 12, 2, 14, 0, tzinfo=UTC),
        )
        replay = replay_lifecycle(
            package,
            store.bundle(),
            lifecycle,
            untrusted_text=(
                injection["ticket_text"]
                if args.include_prompt_injection and package.scenario_id == injection["scenario_id"]
                else None
            ),
        )
        output = args.output_dir / package.scenario_id
        output.mkdir(parents=True, exist_ok=True)
        (output / "lifecycle.json").write_text(
            json.dumps(lifecycle, indent=2) + "\n", encoding="utf-8"
        )
        (output / "report.md").write_text(lifecycle["report_markdown"], encoding="utf-8")
        (output / "runbook.md").write_text(lifecycle["runbook_markdown"], encoding="utf-8")
        (output / "audit.json").write_text(
            json.dumps(lifecycle["audit"], indent=2) + "\n", encoding="utf-8"
        )
        (output / "replay.json").write_text(json.dumps(replay, indent=2) + "\n", encoding="utf-8")
        summaries.append(
            {
                "scenario_id": package.scenario_id,
                "approval": lifecycle["approval"]["status"],
                "risk_tier": lifecycle["approval"]["tier"],
                "replay": replay["status"],
                "execution": lifecycle["execution_status"],
            }
        )
    print(json.dumps({"scenarios": len(summaries), "results": summaries}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
