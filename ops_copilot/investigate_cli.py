"""CLI for deterministic investigation, verification, and risk decisions."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from ops_copilot.contracts import load_registry
from ops_copilot.evidence import EvidenceStore
from ops_copilot.investigation import run_investigation
from ops_copilot.scenarios import load_all_scenarios, load_prompt_injection_fixture


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Run deterministic investigation checks.")
    parser.add_argument("--output-dir", type=Path, default=Path("ops_copilot/data/investigations"))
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
    results = []
    for package in load_all_scenarios(registry):
        store = EvidenceStore(incident_id=f"INC-{package.scenario_id}")
        store.add_fixture(package.evidence, package.scenario_id)
        result = run_investigation(
            package,
            store.bundle(),
            untrusted_text=(
                injection["ticket_text"]
                if args.include_prompt_injection and package.scenario_id == injection["scenario_id"]
                else None
            ),
        )
        output = args.output_dir / f"{package.scenario_id}.json"
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        results.append(
            {
                "scenario_id": package.scenario_id,
                "verifier": result["verifier"]["status"],
                "coverage": result["verifier"]["evidence_coverage"],
                "risk_decision": result["risk_gate"]["decision"],
                "risk_tier": result["risk_gate"]["tier"],
            }
        )
    print(json.dumps({"scenarios": len(results), "results": results}, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
