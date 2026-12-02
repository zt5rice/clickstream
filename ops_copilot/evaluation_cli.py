"""CLI for the deterministic evaluation corpus."""

from __future__ import annotations

import argparse
import json
from datetime import UTC, datetime
from pathlib import Path

from ops_copilot.evaluation import evaluate_all, render_evaluation_report


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run clickstream incident evaluation.")
    parser.add_argument("--output", type=Path, default=Path("ops_copilot/data/evaluation.json"))
    parser.add_argument(
        "--report",
        type=Path,
        default=Path("ops_copilot/data/evaluation-report.md"),
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    evaluation = evaluate_all(generated_at=datetime.now(UTC))
    report = render_evaluation_report(evaluation)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(evaluation, indent=2) + "\n", encoding="utf-8")
    args.report.write_text(report, encoding="utf-8")
    print(json.dumps(evaluation["summary"], indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
