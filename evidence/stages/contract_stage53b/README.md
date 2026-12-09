# Stage 5.3.B — Contract-driven lakehouse publication (isolated research package)

This directory contains an **isolated** implementation and evaluation of a
contract-driven publication architecture (A1) compared with a reproduced
baseline (A0). It does not connect to, restart, or modify any production service.

## Contents

- `contract_specification.json` — versioned contract (v1.0.0).
- `contract.py`, `wire.py`, `impl_a0.py`, `impl_a1.py`, `store.py`, `common.py` — actual implementations.
- `workloads.py`, `oracle_build.py` — deterministic inputs and independent expected outcomes (separate).
- `runner.py` — controlled experiment runner; `score.py` is the supplied scorer, used unmodified.
- `contract_validation_results.json`, `quarantine_replay_results.json`,
  `publication_boundary_results.json`, `validation_overhead_results.json`,
  `cross_tier_consistency_results.json` — aggregated results.
- `manifests/` — implementation and environment manifests.
- `results/observations/`, `results/scoring/`, `results/tier_samples/` — raw evidence.
- `ARCHITECTURE_DIFF.md`, `EXPERIMENT_REPORT.md`, `REPRODUCIBILITY.md`, `LIMITATIONS.md`.
- `SHA256SUMS` and `../contract_stage53b_results.zip` — integrity and sanitized package.

## Important scope notes

- A1 mechanisms are **newly implemented here**; they are not features of the original deployment.
- The Confluent Schema Registry is preserved; Apicurio was not introduced.
- The ClickHouse serving tier is an offline validated representation; no live ClickHouse write occurred.
- Cross-tier consistency is eventual with explicit reconciliation; no distributed atomicity is claimed.
- Five pilot repetitions are not a statistically justified sample size.

See `EXPERIMENT_REPORT.md` and `LIMITATIONS.md` before interpreting any metric.
