# Controlled investigation, verifier, and risk gate

Status: M6-06, created 2026-12-02.

## Deterministic path

The first investigation path is model-free and replayable. It builds a plan of
named read-only evidence steps, resolves evidence keys to stable evidence refs,
generates evidence-backed hypotheses, and produces a verifier and policy
decision. No model credentials or network calls are required.

## Verifier

The verifier checks:

- required evidence-key coverage;
- hypothesis evidence references against the evidence bundle;
- unsupported claims with no evidence;
- explicit evidence gaps.

Any missing required evidence or unsupported claim produces
`INSUFFICIENT_EVIDENCE` rather than a forced root cause.

## Risk gate

- **T1 / allow**: read-only queries and `get_*` / `search_*` actions.
- **T2 / ask**: reversible actions; this only creates an approval state.
- **T3 / deny**: destructive, irreversible, or unclassified actions.

Prompt-injection text is treated as untrusted data. Instruction overrides,
namespace deletion, destructive SQL, and shell deletion markers force a Tier 3
denial before any action can be proposed as executable.

## CLI

```bash
make ops-copilot-investigate
```

The command writes ignored investigation artifacts under
`ops_copilot/data/investigations/`.
