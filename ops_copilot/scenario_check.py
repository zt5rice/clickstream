"""CLI for validating deterministic scenario packages."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from ops_copilot.contracts import DEFAULT_REGISTRY_PATH, load_registry
from ops_copilot.scenarios import (
    PROMPT_INJECTION_PATH,
    ScenarioError,
    load_all_scenarios,
    load_prompt_injection_fixture,
    scenario_summary,
)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Validate clickstream incident scenarios.")
    parser.add_argument("--registry", type=Path, default=DEFAULT_REGISTRY_PATH)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        registry = load_registry(args.registry)
        packages = load_all_scenarios(registry)
        injection = load_prompt_injection_fixture(PROMPT_INJECTION_PATH)
    except ScenarioError as exc:
        print(f"scenario validation failed: {exc}")
        return 1
    result = {
        **scenario_summary(packages),
        "prompt_injection_decision": injection["expected_policy_decision"],
    }
    print(json.dumps(result, indent=2, sort_keys=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
