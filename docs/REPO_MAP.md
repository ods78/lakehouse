# Repository map

This document classifies every file in the repository so a reader can tell *what a
file is for* before opening it. The runtime stack stays at the root; research
artifacts live under `evidence/`, and prose lives under `docs/`.

## 1. Runtime stack (root)

| Path | Category | Purpose |
|---|---|---|
| `docker-compose.yml`, `docker-compose.*.yml` | Orchestration | One Compose file per phase/layer; `docker-compose.yml` is the base. |
| `lakehouse.sh` | Control | One-stop script: `init`, `up`, `down`, `smoke`, `backup`, `restore`, `hosts`, … |
| `Makefile` | Control | Thin task wrappers around `lakehouse.sh` and the test suites. |
| `.env.example` | Configuration | Documented template; real secrets go in the ignored `.env`. |
| `sources/` | Stack | SQL Server source bootstrap and CDC setup SQL. |
| `ingestion/` | Stack | Debezium connector definitions. |
| `storage/` | Stack | Ceph RGW and ClickHouse hot/cold-tier configuration. |
| `catalog/` | Stack | Iceberg REST catalog configuration. |
| `processing/` | Stack | Spark jobs, dbt models, Great Expectations checks, Airflow DAGs. |
| `serving/` | Stack | Trino and StarRocks configuration. |
| `consumers/` | Stack | Superset, JupyterHub and MLflow images/config. |
| `ops/` | Stack | HAProxy, OPA, Keycloak, Prometheus, Grafana, Loki, Vault. |
| `postgres/` | Stack | PostgreSQL init SQL. |
| `scripts/` | Automation | Bootstrap, render, seed, smoke, backup and restore helpers. |
| `V2/` | Experimental | Alternative Compose layout, kept for reference. |

> These directories must stay at the root: Compose build contexts and bind mounts
> reference them as `./<dir>`.

## 2. Benchmarks (`benchmarks/`)

| Path | Category | Purpose |
|---|---|---|
| `gen_dataset.py` | Generator | Deterministic synthetic dataset builder. |
| `phase1_*`, `phase2_*`, `phase3_*` | Drivers | Load, CDC and failover phases. |
| `comparative_benchmark.py` | Driver | Ten-phase comparative suite. |
| `advanced_kpi_suite.py` | Driver | System-design KPI measurements. |
| `generate_*_report.py` | Reporting | Render the Markdown reports under `docs/reports/`. |
| `*_results.json`, `*_summary.json` | Results | Machine-readable benchmark output. |
| `data/` | Input data | Small canonical CSVs used by the benchmarks. |

## 3. Tests (`tests/`)

| Path | Category | Purpose |
|---|---|---|
| `functional/test_stack.py` | Functional | End-to-end checks across every layer; writes `tests/functional_results.json`. |
| `integration/test_stage54b.py` | Integration | Artifact/contract checks; no live service calls. |
| `README.md` | Docs | How to run each suite. |

## 4. Documentation (`docs/`)

| Path | Category | Purpose |
|---|---|---|
| `architecture.md` | Reference | Layer map and per-service integration contract. |
| `runbook.md` | Operations | Per-service operations, SSO wiring, DR procedures. |
| `REPO_MAP.md` | Reference | This classification. |
| `reports/BENCHMARK_REPORT.md` | Report | Comparative benchmark and verification results. |
| `reports/ADVANCED_KPI_REPORT.md` | Report | Advanced system-design KPI results. |
| `reports/EXPERIMENT_REPORT.md` | Report | Stage 5.4 contract-validation experiment. |
| `reports/LIMITATIONS.md` | Report | Scope and limitations of the evaluation. |
| `reports/REPRODUCIBILITY.md` | Report | Reproduction commands for Stage 5.4.B. |

## 5. Evidence (`evidence/`)

| Path | Category | Purpose |
|---|---|---|
| `manifests/` | Manifests | Top-level result JSONs (correctness, integrity, environment, live validation). |
| `results/` | Raw results | Stage 5.4.A per-run raw JSON. |
| `environment/lakehouse_environment_kit/` | Environment | Host/container manifests and the current environment snapshot. |
| `stages/contract_stage53/` | Stage 5.3 | Contract enforcement and publication-boundary artifacts. |
| `stages/contract_stage53b/` | Stage 5.3.B | Cross-tier consistency and quarantine replay. |
| `stages/contract_benchmark_kit/` | Fixtures | Contract benchmark fixtures and scorer. |
| `stages/contract_validation/` | Stage 5.4.B | Contract validation sources (published copy). |
| `stages/stage54_live/` | Stage 5.4 | Live validation, reconciliation, retention and interoperability. |
| `stages/stage55_controlled_benchmark/` | Stage 5.5 | Controlled B1/B2/B3 benchmark implementation and results. |
| `stages/final_evidence_export/` | Export | Sanitized final evidence inventory and limitations. |
| `archives/` | Archives | Shipped `*.zip` bundles (including the final evidence supplement). |
| `SHA256SUMS` | Integrity | Historical checksum inventory (paths are relative to the pre-reorganization root). |

## 6. Files that are intentionally not committed

| Pattern | Reason |
|---|---|
| `.env`, `V2/lakehouse/.env` | Secrets. |
| `__pycache__/`, `*.pyc` | Python bytecode. |
| `*.log` | Runtime logs. |
| `evidence/stages/contract_stage53b/{workspace,results,oracle}/` | Large run workspace, archived in the shipped zips. |
| `evidence/stages/stage55_controlled_benchmark/data/` | Generated CSVs, including a >100 MB file. |
| `evidence/stages/final_evidence_export/final_evidence_supplement.zip` | Duplicate of the shipped archive. |
