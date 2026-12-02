# Incident lifecycle: approval, report, runbook, audit, replay

Status: M6-07, created 2026-12-02.

## Lifecycle

The deterministic investigation result is transformed into:

- an explicit approval state;
- an incident report;
- a review-oriented runbook;
- an append-only audit trail;
- a replay manifest and replay result;
- an optional recorded recovery-verification record.

The lifecycle never executes remediation. Tier 2 actions are only `PENDING`
until a human approves or rejects them; approval changes state and audit, not a
workload.

## Approval states

- `NOT_REQUIRED` for Tier 1 read-only actions.
- `PENDING` for Tier 2 reversible actions.
- `DENIED` for Tier 3 actions.
- `APPROVED` / `REJECTED` after a human decision on a pending request.

Every state keeps `execution_status: not_executed`.

## Replay

The replay manifest stores the scenario, sanitized evidence bundle, action,
untrusted-text input, investigation timestamp, input digest, and investigation
result digest. Replay re-runs the deterministic investigation with the same
timestamp and compares the result digest.

Recovery verification can be passed as a recorded/simulated object. It does not
trigger a command or mutate Kubernetes, databases, or queues.
