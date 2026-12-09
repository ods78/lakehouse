# Evidence

Research artifacts from Stages 5.3 through 5.5. Code paths (`sources/`, `processing/`,
`serving/`, …) stay at the repository root; everything here is produced output,
fixtures, or reproduction material.

| Directory | Contents |
|---|---|
| `manifests/` | Top-level result JSONs: correctness, dataset integrity, environment, live contract validation and quarantine replay. |
| `results/` | Stage 5.4.A raw per-run JSON (`raw/<run_id>/`). |
| `environment/lakehouse_environment_kit/` | Host and container manifests, plus the current environment snapshot used by the benchmark report. |
| `stages/contract_stage53/` | Stage 5.3 contract enforcement, scoring and publication-boundary artifacts. |
| `stages/contract_stage53b/` | Stage 5.3.B cross-tier consistency and quarantine replay. |
| `stages/contract_benchmark_kit/` | Contract benchmark fixtures, `score.py` and the kit test. |
| `stages/contract_validation/` | Stage 5.4.B contract-validation sources (published copy). |
| `stages/stage54_live/` | Stage 5.4 live validation, reconciliation/retention and interoperability. |
| `stages/stage55_controlled_benchmark/` | Stage 5.5 controlled B1/B2/B3 pilot, microbenchmarks and reports. |
| `stages/final_evidence_export/` | Sanitized final evidence inventory, limitations and README. |
| `archives/` | Shipped `*.zip` bundles, including the final evidence supplement. |

## Notes

- `SHA256SUMS` is a historical inventory. Its paths are relative to the repository
  root **before** the evidence directories were grouped under `evidence/`; it is kept
  unchanged as evidence rather than rewritten.
- Large generated inputs (CSVs, run workspaces, duplicate archive bytes) are excluded
  by `.gitignore` and travel inside the shipped zips under `archives/`.
- Stage directories are self-contained: each keeps its own scripts, manifests and
  results, so it can be reproduced independently.
