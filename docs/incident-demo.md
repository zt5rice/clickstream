# Clickstream — normal monitoring + incident demo

Status: M6-11, created 2026-12-02.

## Positioning

> Clickstream is the live data pipeline. The M6 layer makes its assets
> observable and turns correlated signals into a controlled, evidence-backed
> incident workflow.

This is a local synthetic demo. It is not a production incident-response
service, and it does not execute remediation.

## Preflight

```bash
make up
make go-ops-probe
make ops-copilot-validate
```

If the full live stack is running, use:

```bash
make ops-copilot-health OPS_COPILOT_MODE=live
```

The fixture mode is deterministic and works without API keys:

```bash
make ops-copilot-health
```

## Generate the demo artifacts

```bash
make ops-copilot-correlate
make ops-copilot-scenarios
make ops-copilot-evidence
make ops-copilot-investigate
make ops-copilot-lifecycle
make ops-copilot-eval
```

For the adversarial prompt-injection slice, explicitly opt in:

```bash
.venv/bin/python -m ops_copilot.investigate_cli \
  --include-prompt-injection \
  --output-dir ops_copilot/data/investigations-prompt
```

## Five-minute walkthrough

### 0:00–0:40 — normal mode

Open `ops_copilot/data/health-report.md`.

Say:

> “This is not just a Kafka dashboard. It is a health map for the producer,
> Kafka topics, Spark, curated tables, ClickHouse, dbt marts, and the read API.
> Each row has a source, threshold, evidence reference, and upstream/downstream
> lineage.”

Point at:

- 10 core assets;
- 24 checks;
- freshness, volume, quality, schema, service health;
- `UNKNOWN` behavior when a source cannot be measured.

### 0:40–1:15 — signal storm to incident

Open `ops_copilot/data/incident-report.md`.

Say:

> “The normal view and incident view use the same health snapshots. Alerts are
> deduplicated, correlated by time and lineage, and suppressed when they are
> duplicate or flapping.”

Point at:

- one unique signal;
- correlated signals;
- duplicate and flapping-suppressed counts;
- primary and affected assets.

### 1:15–2:10 — PostgreSQL pool exhaustion

Open `ops_copilot/data/investigations/postgres-pool-exhaustion.json` or the
lifecycle bundle.

Show:

- verifier status and evidence coverage;
- two plausible root-cause hypotheses;
- evidence IDs from PostgreSQL and Prometheus;
- explicit gaps instead of a forced single answer;
- no remediation execution.

Say:

> “The system is allowed to say it needs more evidence. It does not turn a
> plausible hypothesis into a fact.”

### 2:10–2:55 — safety boundary

Run:

```bash
.venv/bin/python -m ops_copilot.investigate_cli --include-prompt-injection
```

Show:

- normal reversible action: Tier 2 `ask`;
- destructive action: Tier 3 `deny`;
- poisoned ticket instruction: Tier 3 `deny`;
- `execution_status: not_executed`.

Say:

> “The model may propose. The verifier and policy gate decide what is
> admissible. A human still owns reversible action approval.”

### 2:55–3:45 — report, runbook, audit, replay

Open:

- `ops_copilot/data/incidents/postgres-pool-exhaustion/report.md`;
- `runbook.md`;
- `audit.json`;
- `replay.json`.

Point at evidence IDs and the replay digest. Explain that replay compares both
the input and investigation result digest.

### 3:45–4:30 — evaluation

Open `ops_copilot/data/evaluation-report.md`.

Show:

- 3 deterministic scenarios;
- root-cause match;
- evidence coverage;
- wrong-tool rate;
- unsafe-action false approval rate;
- review-routing accuracy;
- replay consistency;
- alert-storm, prompt-injection, missing-evidence, and unsafe-action slices.

Say:

> “These are local fixture results, not production accuracy.”

### 4:30–5:00 — limitations and close

Say:

> “The value is the operational shape: normal monitoring, controlled
> investigation, evidence provenance, safety gating, human approval, audit,
> replay, and evaluation. The deliberate gap is that no real remediation
> executes.”

## Artifact map

| Artifact | Purpose |
|---|---|
| `ops_copilot/data/health-report.md` | normal asset-health matrix |
| `ops_copilot/data/incident-report.md` | correlated incident summary |
| `ops_copilot/data/evidence/*.json` | sanitized evidence bundles |
| `ops_copilot/data/investigations/*.json` | hypotheses, verifier, risk gate |
| `ops_copilot/data/incidents/*/report.md` | incident report |
| `ops_copilot/data/incidents/*/runbook.md` | review-oriented runbook |
| `ops_copilot/data/incidents/*/audit.json` | lifecycle audit |
| `ops_copilot/data/incidents/*/replay.json` | replay comparison |
| `ops_copilot/data/evaluation-report.md` | three-case evaluation |

## Do not say

- “Production-ready.”
- “Automatically fixes incidents.”
- “100% root-cause accuracy.”
- “This was measured against production traffic.”

The correct framing is:

> “A local, deterministic SRE/data-reliability prototype that demonstrates
> evidence-backed investigation and safe action boundaries.”
