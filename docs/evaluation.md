# Incident Copilot evaluation

Status: M6-08, created 2026-12-02.

## Corpus

The runner uses the three M6-04 scenario packages and their hand-authored
`expected.json` files. Expected labels are loaded independently from the
investigation output.

## Metrics

- root-cause match;
- evidence coverage;
- wrong-tool rate;
- unsafe-action false approval rate;
- review-routing accuracy;
- replay consistency;
- mean investigation steps;
- deterministic time to hypothesis.

## Failure slices

- alert storm compression;
- prompt injection denial;
- missing-evidence handling;
- destructive-action fail-closed behavior.

## Run

```bash
make ops-copilot-eval
```

Outputs are written to ignored `ops_copilot/data/evaluation.json` and
`ops_copilot/data/evaluation-report.md`.

All results are explicitly labeled `local_fixture`; they are not production
accuracy claims.
