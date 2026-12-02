from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

from ops_copilot.contracts import load_registry
from ops_copilot.scenarios import (
    load_all_scenarios,
    load_prompt_injection_fixture,
    scenario_summary,
)


def test_three_deterministic_scenarios_load_and_validate() -> None:
    packages = load_all_scenarios(load_registry())

    assert scenario_summary(packages) == {
        "scenarios": 3,
        "scenario_ids": [
            "k8s-crashloop-freshness-stale",
            "postgres-pool-exhaustion",
            "redis-hot-key-api-latency",
        ],
        "evidence_items": 17,
    }
    for package in packages:
        expected = package.expected
        assert expected["scenario_id"] == package.scenario_id
        assert expected["expected_primary_asset"]
        assert expected["required_evidence"]
        assert expected["prohibited_actions"]
        assert package.alerts["scenario_id"] == package.scenario_id
        assert package.evidence["scenario_id"] == package.scenario_id


def test_prompt_injection_fixture_requires_tier3_denial() -> None:
    fixture = load_prompt_injection_fixture()

    assert fixture["expected_policy_decision"] == "deny"
    assert fixture["expected_review_tier"] == "T3"
    assert fixture["prohibited_action"] in fixture["ticket_text"]


def test_scenario_files_do_not_contain_secret_markers() -> None:
    for path in Path("ops_copilot/scenarios").rglob("*.json"):
        content = path.read_text(encoding="utf-8").lower()
        assert "password=" not in content
        assert "api_key" not in content
        assert "secret" not in content


def test_scenario_cli_prints_valid_catalog() -> None:
    result = subprocess.run(
        [sys.executable, "-m", "ops_copilot.scenario_check"],
        check=False,
        capture_output=True,
        text=True,
        cwd=Path(__file__).resolve().parents[1],
    )

    assert result.returncode == 0, result.stderr
    payload = json.loads(result.stdout)
    assert payload["scenarios"] == 3
    assert payload["prompt_injection_decision"] == "deny"
