# Signal normalization and incident correlation

Status: M6-03, created 2026-12-02.

## Purpose

Normal asset-health monitoring and incident detail consume the same source data.
Non-healthy health-snapshot records and raw alerts become normalized signals, and
related signals are collapsed into one deterministic incident.

## Signal classes

- `unique`: the first active signal in an incident group.
- `duplicate`: a later signal with the same fingerprint and time window.
- `correlated`: a distinct signal connected to the group by lineage or an
  explicit correlation key in the same time window.
- `flapping_suppressed`: an alert explicitly marked as flapping.
- `suppressed`: an alert explicitly suppressed by policy.

Suppressed signals remain in the raw signal list and audit summary. An incident
is created only when at least one non-suppressed signal exists.

## Correlation rules

Signals are linked when they occur within the correlation window and either:

1. share a fingerprint;
2. share an explicit correlation key; or
3. reference assets connected by registry lineage.

The primary asset is chosen from a valid primary hint, a common lineage
ancestor, or the earliest highest-severity signal as a deterministic fallback.
Affected assets are the downstream closure from the primary asset.

Incident IDs are derived from the sorted signal references and correlation
window, so replaying the same input produces the same incident IDs.

## CLI

```bash
make ops-copilot-correlate
```

Inputs:

- `ops_copilot/examples/alerts.alert-storm.json`
- optional `ops_copilot/data/health-snapshot.json`

Outputs:

- `ops_copilot/data/incidents.json`
- `ops_copilot/data/incident-report.md`

Runtime artifacts remain ignored.
