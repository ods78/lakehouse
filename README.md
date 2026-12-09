# LakeHouse

[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)](https://docs.docker.com/compose/)
[![SQL Server](https://img.shields.io/badge/SQL%20Server-2022-CC2927?logo=microsoftsqlserver&logoColor=white)](https://www.microsoft.com/sql-server)
[![Kafka](https://img.shields.io/badge/Kafka-3.9-231F20?logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Spark](https://img.shields.io/badge/Spark-3.5-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Iceberg](https://img.shields.io/badge/Iceberg-1.6-2E7D32)](https://iceberg.apache.org/)
[![Trino](https://img.shields.io/badge/Trino-476-DD00A1)](https://trino.io/)
[![ClickHouse](https://img.shields.io/badge/ClickHouse-24.8-FFCC01?logo=clickhouse&logoColor=black)](https://clickhouse.com/)
[![StarRocks](https://img.shields.io/badge/StarRocks-3.3-4A90D9)](https://www.starrocks.io/)
[![Ceph](https://img.shields.io/badge/Ceph-Reef-EA3A3A)](https://ceph.io/)

A single-host **Docker Compose Lakehouse** that wires the full modern data stack end to
end — sources, CDC ingestion, object storage, a hot analytical tier, Spark processing,
an Iceberg REST catalog, three query engines, BI/notebook/ML consumers, and the
cross-cutting operations layer (auth, secrets, governance, observability, edge routing).

> **Sources → Ingestion & Contracts → Storage & Hot Tier → Processing & Orchestration → Table Format & Catalog → Serving → Consumers**, with auth, secrets, observability, governance and edge routing across every layer.

The project is designed as a **reproducible local reference architecture**: every
service is pinned, every credential is generated locally, and every layer can be
started, inspected and torn down independently. It is intentionally single-host, so
the trade-offs of a real distributed lakehouse are visible without needing a cluster.

---

## 📑 Table of Contents

- [What You Get](#-what-you-get)
- [Architecture](#-architecture)
- [Layers & Services](#layers--services)
- [Data Flow](#-data-flow)
- [Repository Layout](#-repository-layout)
- [Prerequisites](#prerequisites)
- [Quick Start](#-quick-start)
- [Control Commands](#control-commands)
- [Configuration](#configuration)
- [Storage & Serving Tiers](#storage--serving-tiers)
- [Security & Governance](#security--governance)
- [Observability](#observability)
- [Benchmark Suite](#-benchmark-suite)
- [Testing](#testing)
- [Research Evidence](#research-evidence)
- [Operations](#operations)
- [Troubleshooting](#troubleshooting)
- [Documentation](#-documentation)
- [Limitations](#limitations)

---

## ✨ What You Get

| Capability | Implementation |
|---|---|
| **Change data capture** | SQL Server 2022 CDC → Debezium 2.7 → Kafka 3.9 (KRaft) |
| **Object storage** | Ceph RGW exposing an S3 API with dedicated buckets per concern |
| **Open table format** | Apache Iceberg 1.6 with a REST catalog backed by PostgreSQL |
| **Batch processing** | Spark 3.5 bronze/silver jobs with idempotent watermarks |
| **Data quality** | Great Expectations checks gating the silver → marts path |
| **Transformations** | dbt-trino staging and mart models |
| **Orchestration** | Airflow 2.10 (LocalExecutor) with CDC and daily batch DAGs |
| **Hot analytical tier** | ClickHouse 24.8 with TTL offload to S3 cold storage |
| **Federated SQL** | Trino 476 over Iceberg, with OPA-backed access control |
| **Concurrent OLAP** | StarRocks 3.3 FE+BE over the same Iceberg catalog |
| **BI & notebooks** | Superset 4.1, JupyterHub 5.2, MLflow 2.19 |
| **Identity** | Keycloak 26.6 realm with pre-registered clients and SSO |
| **Secrets** | Vault 1.17 file backend, initialized by the control script |
| **Governance** | OPA policies for Trino (admin vs. analyst access) |
| **Observability** | Prometheus, Grafana, Loki, Promtail and OpenMetadata |
| **Edge routing** | HAProxy host-based routing (`*.lakehouse.local`) + optional Keepalived |
| **Benchmarks** | 3-phase empirical suite, 10-phase comparative suite and an advanced KPI suite |
| **Tests** | 32-check functional suite + artifact/contract integration suite |
| **Research evidence** | Reproducible Stage 5.3–5.5 artifacts with checksums and reports |

## 🏗 Architecture

```mermaid
flowchart LR
    subgraph Sources
        MSSQL[(SQL Server 2022<br/>CDC)]
        NiFi[NiFi<br/>batch / files / APIs]
    end
    subgraph Ingestion
        DBZ[Debezium 2.7]
        K[Kafka 3.9<br/>+ Schema Registry]
    end
    subgraph Storage
        S3[(Ceph RGW<br/>S3)]
        CH[(ClickHouse 24.8<br/>hot tier)]
    end
    subgraph Processing
        SP[Spark 3.5<br/>bronze/silver]
        GE[Great Expectations<br/>DQ gate]
        DBT[dbt-trino<br/>marts]
        AF[Airflow 2.10<br/>orchestration]
    end
    subgraph Serving
        TR[Trino 476]
        SR[StarRocks 3.3]
    end
    subgraph Consumers
        SS[Superset 4.1]
        JH[JupyterHub]
        ML[MLflow]
    end

    MSSQL -- CDC --> DBZ --> K
    K -- bronze job --> SP
    SP --> S3
    NiFi --> S3
    SP -- silver --> S3
    SP --> GE --> DBT --> TR
    S3 --> TR
    S3 --> SR
    CH -- TTL --> S3
    SS --> TR & SR & CH
    JH & ML --> S3
```

### Design principles

- **One catalog, many engines.** Spark writes through the Iceberg REST catalog; Trino and
  StarRocks read the same tables and metadata immediately, with ACID snapshots and time
  travel.
- **Separation of hot and cold.** ClickHouse serves low-latency queries and offloads cold
  parts to Ceph S3 via a TTL policy; Trino federates the cold/Iceberg tier.
- **Idempotent bootstrap.** Every one-time step (`bootstrap-ceph`, `seed-mssql`,
  `register-cdc`, `starrocks-add-be`, `vault-init`) can be re-run safely.
- **Local-first security.** Secrets are generated into `.env`, rendered into configs at
  init time, and never committed. Vault, OPA and Keycloak demonstrate the production
  patterns without external dependencies.
- **Evidence over claims.** Benchmarks and research stages ship with raw results,
  manifests, checksums and reproduction commands.

## Layers & Services

| Phase | Layer | Services |
|:---:|---|---|
| 0 | Foundation | Shared PostgreSQL 16.6 (7 databases) and the `lakehouse` bridge network with static IPs for Ceph |
| 1 | Sources | SQL Server 2022 (CDC-enabled `lakehouse_src.dbo.customers`) |
| 2 | Ingestion & Contracts | Kafka 3.9 (KRaft), Schema Registry 7.7, Debezium 2.7, NiFi 1.28, Kafka UI |
| 3 | Storage & Hot Tier | Ceph MON+MGR+OSD+RGW (S3), ClickHouse 24.8 (TTL → S3 cold volume) |
| 4 | Processing & Orchestration | Spark 3.5 (Iceberg + Kafka jars), Airflow 2.10 (LocalExecutor), dbt-trino, Great Expectations |
| 5 | Table Format & Catalog | Iceberg REST catalog 1.6 (JDBC/Postgres backend, S3FileIO → Ceph) |
| 6 | Serving | Trino 476 (REST catalog + native S3), StarRocks 3.3 (FE+BE) |
| 7 | Consumers | Superset 4.1, JupyterHub 5.2 (+DockerSpawner), MLflow 2.19 (S3 artifacts) |
| 8 | Cross-cutting Ops | Vault 1.17, Keycloak 26.6, OpenMetadata 1.6 (+OpenSearch), Prometheus / Grafana / Loki / Promtail, OPA, HAProxy (+ optional Keepalived) |

All versions are pinned in [`.env.example`](.env.example) and can be overridden in `.env`.

## 🔁 Data Flow

```text
SQL Server --CDC(Debezium)--> Kafka --bronze job--> Iceberg bronze (Ceph S3)
NiFi --batch/files/APIs------> s3://lake-landing  -+
                                                  v
                        Spark silver (dedup) -> Iceberg silver (Ceph S3)
                                                  |
                          Great Expectations DQ gate (via Trino)
                                                  v
                        dbt marts (staging/dim via Trino)
                                                  |
        +-----------------+----------------------+
        v                 v                      v
    Trino 476       StarRocks FE/BE        ClickHouse hot tier (TTL -> S3)
        ^                 ^                      ^
        +-------- Superset (BI) ----------------+
                      + JupyterHub/MLflow (artifacts on Ceph)
```

**Pipeline stages**

1. **Contracts** — Debezium emits Debezium-JSON envelopes; Schema Registry holds Avro
   schemas for any Avro producers. Kafka auto-creates the `lakehouse.*`, `connect-*` and
   `schemahistory.*` topics.
2. **Bronze** — `processing/spark/jobs/bronze_cdc.py` parses Kafka events into the
   append-only `lakehouse.bronze.customers` table with a Kafka-offset watermark.
3. **Silver** — `processing/spark/jobs/silver_customers.py` keeps the latest event per
   customer id and overwrites the silver partitions.
4. **DQ gate** — `processing/great-expectations/dq_checks.py` validates the silver table
   through Trino (non-null id/name/email, email pattern).
5. **Marts** — dbt builds `stg_customers` (view) and `dim_customers` (table) into
   `lakehouse.analytics*`.
6. **Orchestration** — Airflow runs `lakehouse_cdc` every 15 minutes
   (bronze → silver → DQ → dbt) and `lakehouse_batch` daily (landing check → silver
   refresh → hot-tier check).

## 📁 Repository Layout

```text
LakeHouse/
├── lakehouse.sh             # one-stop control script (init/up/smoke/backup/...)
├── Makefile                 # thin shortcuts over lakehouse.sh
├── docker-compose*.yml      # one compose file per phase/layer
├── .env.example             # documented template (real .env is generated and ignored)
├── sources/                 # SQL Server source + CDC bootstrap
├── ingestion/               # Debezium connector definitions
├── storage/                 # Ceph + ClickHouse hot/cold tier
├── catalog/                 # Iceberg REST catalog config
├── processing/              # Spark jobs, dbt, Great Expectations, Airflow
├── serving/                 # Trino / StarRocks
├── consumers/               # Superset / JupyterHub / MLflow
├── ops/                     # HAProxy, OPA, Keycloak, observability stack
├── postgres/                # shared PostgreSQL init
├── scripts/                 # bootstrap, render, seed, smoke, backup, restore
├── benchmarks/              # benchmark drivers, datasets and results
├── tests/
│   ├── functional/          # end-to-end stack checks
│   └── integration/         # artifact/contract checks (no live calls)
├── docs/
│   ├── architecture.md      # layer map and per-service integration contract
│   ├── runbook.md           # operations, SSO, DR procedures
│   ├── REPO_MAP.md          # classification of the whole tree
│   └── reports/             # benchmark, KPI and experiment reports
├── evidence/                # research artifacts, kept out of the code paths
│   ├── manifests/           # top-level result JSONs
│   ├── results/             # Stage 5.4.A raw runs
│   ├── environment/         # environment manifests kit
│   ├── stages/              # Stage 5.3, 5.3.B, 5.4, 5.5 implementations + results
│   ├── archives/            # shipped *.zip evidence bundles
│   └── SHA256SUMS           # historical checksum inventory
└── V2/                      # next-iteration compose layout (experimental)
```

> The runtime stack directories stay at the repository root because the Compose files,
> Docker build contexts and `lakehouse.sh` address them by relative path. See
> [`docs/REPO_MAP.md`](docs/REPO_MAP.md) for a file-by-file classification.

## Prerequisites

| Requirement | Notes |
|---|---|
| Docker Engine 24+ with Compose v2 | Single host is sufficient; no Kubernetes needed |
| ~8 GB RAM minimum | Ceph OSDs, Spark, ClickHouse and OpenSearch are the heavy consumers; 16 GB is comfortable |
| ~30 GB free disk | Images, Ceph data, ClickHouse cold tier and backups |
| Linux or macOS | Linux is the tested path; on macOS expect slower Ceph/Spark I/O |
| Sudo (optional, once) | Only to add `*.lakehouse.local` entries to `/etc/hosts` |
| `openssl` | Used by `lakehouse.sh init` to generate secrets |

Free host ports are listed in [Host Ports](#host-ports). The defaults avoid common
conflicts (`5050`, `5433`, `6333`, `8082`, `8088`, `9443`, `27017`).

### Host Ports

All ports live in `.env`; print the current mapping with `./lakehouse.sh urls`.

| Service | Host Port | Service | Host Port |
|---|---:|---|---:|
| HAProxy edge (HTTP) | `10080` | Superset | `18888` |
| SQL Server | `11433` | Grafana | `13000` |
| PostgreSQL | `15432` | JupyterHub | `18500` |
| Kafka | `19092` | MLflow | `18501` |
| Schema Registry | `18081` | Keycloak | `18088` |
| Debezium Connect | `18083` | Vault | `18200` |
| Kafka UI | `18090` | OpenMetadata | `18558` |
| NiFi | `18443` | OpenSearch | `19200` |
| Ceph RGW (S3) | `18800` | Prometheus | `19090` |
| ClickHouse HTTP / Native | `18123` / `19000` | OPA | `18191` |
| Spark Master / UI | `17077` / `18084` | StarRocks MySQL / HTTP | `19030` / `18030` |
| Airflow | `18085` | Loki | `13100` |
| Iceberg REST Catalog | `18181` | Trino | `18430` |

## 🚀 Quick Start

```bash
git clone https://github.com/ods78/lakehouse.git
cd lakehouse

# 1. Generate .env, render templates and build the custom images.
./lakehouse.sh init

# 2. Start every layer in dependency order.
./lakehouse.sh up all

# 3. One-time bootstrap steps (all idempotent).
./lakehouse.sh bootstrap-ceph      # S3 user + buckets, waits for HEALTH_OK
./lakehouse.sh seed-mssql          # CDC setup + sample rows
./lakehouse.sh register-cdc        # Debezium SQL Server connector
./lakehouse.sh starrocks-add-be    # register the BE with the FE
./lakehouse.sh vault-init          # init/unseal Vault and store a demo secret

# 4. Verify the whole stack.
./lakehouse.sh smoke

# 5. Print every UI endpoint and credential.
./lakehouse.sh urls
```

> 💡 `./lakehouse.sh init` generates all secrets into `.env` and renders
> `{{PLACEHOLDER}}` templates into the real config files. **Never commit `.env`.**

### Start incrementally

If you want to inspect each layer before moving on, start phases in dependency order:

```bash
./lakehouse.sh up storage
./lakehouse.sh bootstrap-ceph
./lakehouse.sh up sources
./lakehouse.sh up ingestion
./lakehouse.sh register-cdc
./lakehouse.sh up catalog
./lakehouse.sh up processing
./lakehouse.sh up serving
./lakehouse.sh starrocks-add-be
./lakehouse.sh up consumers
./lakehouse.sh up ops
```

`./lakehouse.sh up all` performs the same order with the dependency graph already
resolved by Compose.

### What "smoke" checks

`./lakehouse.sh smoke` runs the functional suite against the live stack: containers,
PostgreSQL, the Docker network, SQL Server CDC, Debezium, Kafka topics, a live CDC event,
Schema Registry, Ceph health/buckets, S3 round-trip, ClickHouse queries and the cold-tier
policy, the Iceberg REST catalog, Spark → Iceberg, Trino reads and OPA enforcement,
StarRocks, Airflow, Superset, MLflow, JupyterHub, Keycloak, Vault, OPA, Prometheus, Loki,
Grafana, OpenMetadata and HAProxy.

## Control Commands

The canonical interface is `./lakehouse.sh`; `Makefile` only wraps the common calls.

| Command | Purpose |
|---|---|
| `./lakehouse.sh init` | Create `.env` (if missing), generate secrets, render configs, build images |
| `./lakehouse.sh up [phase\|all]` | Start a phase and its dependencies |
| `./lakehouse.sh down [phase\|all]` | Stop a phase |
| `./lakehouse.sh stop [phase\|all]` | Stop containers without removing them |
| `./lakehouse.sh restart [phase\|all]` | Recreate a phase |
| `./lakehouse.sh status` | Show container status |
| `./lakehouse.sh logs [service]` | Follow logs (all services or one) |
| `./lakehouse.sh build` | Build the custom images |
| `./lakehouse.sh pull` | Pull all pinned upstream images |
| `./lakehouse.sh smoke` | Run the end-to-end functional suite |
| `./lakehouse.sh bootstrap-ceph` | Create the S3 user and buckets |
| `./lakehouse.sh seed-mssql` | Enable CDC and insert sample rows |
| `./lakehouse.sh register-cdc` | Register the Debezium connector |
| `./lakehouse.sh starrocks-add-be` | Register the StarRocks backend |
| `./lakehouse.sh vault-init` | Initialize and unseal Vault |
| `./lakehouse.sh backup` | Dump PostgreSQL, archive volumes, upload to S3 |
| `./lakehouse.sh restore <ts>` | Restore a backup timestamp |
| `./lakehouse.sh reset` | Tear everything down and remove volumes |
| `./lakehouse.sh hosts` | Print the `/etc/hosts` entries for `*.lakehouse.local` |
| `./lakehouse.sh urls` | Print every UI endpoint and credential |

**Phases:** `base`, `sources`, `ingestion`, `storage`, `catalog`, `processing`, `serving`,
`consumers`, `ops`, `ops-ha`, `all`.

## Configuration

`.env` is generated from [`.env.example`](.env.example) on first `init`. The template is
the authoritative list of variables; the most important groups are:

| Group | Examples | Notes |
|---|---|---|
| Project & timezone | `COMPOSE_PROJECT_NAME`, `TZ` | Used for container naming and logs |
| Networking | `LAKEHOUSE_SUBNET`, `CEPH_*_IP` | Static IPs for Ceph; keep the subnet free on the host |
| Host ports | `*_HOST_PORT` | See [Host Ports](#host-ports) |
| Image versions | `SPARK_VERSION`, `TRINO_VERSION`, `CLICKHOUSE_VERSION`, … | All pinned; override to test upgrades |
| S3 credentials | `CEPH_ACCESS_KEY_ID`, `CEPH_SECRET_ACCESS_KEY` | Filled by `bootstrap-ceph` |
| Service credentials | `POSTGRES_PASSWORD`, `CLICKHOUSE_PASSWORD`, `AIRFLOW_*`, `SUPERSET_*`, `NIFI_*`, `MSSQL_*`, `KEYCLOAK_*`, `GRAFANA_*` | Generated by `init` |
| Policy | `OPA_ADMIN_USERS`, `JUPYTERHUB_ALLOWED_USERS` | Comma-separated identities |

**Template rendering.** `scripts/render-configs.sh` expands `{{PLACEHOLDER}}` markers in:

- `storage/clickhouse/config.d/storage.xml.tmpl` → `storage.xml`
- `serving/trino/etc/catalog/lakehouse.properties.tmpl` → `lakehouse.properties`

The rendered files are the ones mounted into containers; the templates are the
committed source of truth. Re-run `./lakehouse.sh init` (or the render script) after
changing Ceph credentials.

**Secrets hygiene.** `.env`, `ops/vault/keys/`, backups and rendered configs are ignored
by Git. If you fork this repository, rotate any credentials that ever appeared in a
committed file.

## Storage & Serving Tiers

### Ceph RGW buckets

| Bucket | Owner | Contents |
|---|---|---|
| `lake-iceberg` | Iceberg REST catalog | ACID data and metadata under `warehouse/<ns>/<table>/` |
| `lake-landing` | NiFi | Raw batch/file/API payloads by source and date |
| `lake-cdc` | Debezium consumers | Optional archived CDC payloads |
| `lake-mlflow` | MLflow | Run artifacts |
| `lake-clickhouse` | ClickHouse | TTL-offloaded cold parts of `lakehouse.hot_events` |
| `lake-backups` | Backup script | `backups/<ts>/` archives |

### The single Iceberg catalog

`iceberg-rest` (1.6.0) is the only catalog:

- **Backend:** `lakehouse-postgres:5432/iceberg_catalog` (JDBC catalog)
- **Storage:** S3FileIO against Ceph RGW (signature-based; clients need no Hadoop S3A)
- **Namespaces:** `bronze` (raw CDC), `silver` (current state), `analytics*` (dbt)

| Client | Wiring |
|---|---|
| Spark 3.5 | `spark.sql.catalog.lakehouse.type=rest`, `uri=http://iceberg-rest:8181` |
| Trino 476 | `serving/trino/etc/catalog/lakehouse.properties` (REST + native S3) |
| StarRocks 3.3 | Iceberg external catalog registered via FE SQL |

### Query engines

- **Trino** — single-node coordinator with the `lakehouse` (Iceberg) and `memory`
  catalogs. Access control is delegated to OPA per query.
- **StarRocks** — FE+BE for concurrent OLAP; register the BE with
  `./lakehouse.sh starrocks-add-be` and create materialized views over Iceberg.
- **ClickHouse** — `lakehouse.hot_events` MergeTree with
  `TTL ... TO VOLUME 'cold'` pointing at the `s3_cold` disk on Ceph.

## Security & Governance

| Component | Role |
|---|---|
| **Keycloak 26.6** | Realm `lakehouse` imported automatically; clients pre-registered for Superset, Airflow, NiFi, JupyterHub, Grafana and OpenMetadata; users `admin` and `analyst` |
| **OPA 1.0** | `ops/opa/policies/trino.rego`; admins from `OPA_ADMIN_USERS` get full access, `analyst` is SELECT-only; Trino calls `POST /v1/data/trino/allow` per query |
| **Vault 1.17** | File backend; `vault-init` stores PostgreSQL credentials at `secret/lakehouse/postgres`; the root token stays in the ignored `ops/vault/keys/init.json` |
| **Secrets rendering** | `.env` → `{{PLACEHOLDER}}` templates → mounted configs; no secret is baked into an image |

## Observability

- **Prometheus** scrapes Prometheus, Trino, StarRocks, OpenMetadata and Ceph RGW.
- **Grafana** provisions the Prometheus and Loki datasources plus a *LakeHouse Overview*
  dashboard.
- **Loki + Promtail** ship logs from every `lakehouse` Compose container.
- **OpenMetadata + OpenSearch** provide the metadata catalog and ingestion pipelines
  (the pipeline client points at the Airflow REST API).
- **HAProxy** provides host-based routing for all UIs on `:10080` and a stats page on
  `:18404`. **Keepalived** is an optional two-host VRRP overlay (`ops-ha`).

## 📊 Benchmark Suite

The repository ships three complementary benchmark layers. All drivers live in
[`benchmarks/`](benchmarks/) and write machine-readable JSON next to the scripts.

### 1. Three-phase empirical suite

Dataset: deterministic TPC-DS-like data (2 M-row `lineorder`, 100 k customers, 50 k
products, seed 42) generated by [`benchmarks/gen_dataset.py`](benchmarks/gen_dataset.py).
The same rows are loaded into ClickHouse and Iceberg so both engines run identical
queries.

| Phase | Test | Headline result |
|:---:|---|---|
| 1 | Analytical queries — Trino/Iceberg vs ClickHouse | ClickHouse **9.2–15.1× faster** (medians 0.042–0.070 s vs 0.451–0.867 s) |
| 1 | Load test — k6, 50 VUs on ClickHouse | p95 **692 ms**, **0%** errors, **141.8 req/s** |
| 2 | CDC ingestion — SQL Server → Debezium → Kafka → ClickHouse, 1 M rows | E2E **51.1 s**; ClickHouse stores it in **27.0 MB** (2.74× compression) |
| 3 | Failover — single-node ClickHouse restart under load via HAProxy | **12.3 s** unavailability window, clean 503s, instant recovery |

```bash
python3 benchmarks/phase1_query_latency.py && \
k6 run benchmarks/phase1_loadtest.js && \
python3 benchmarks/phase2_cdc_ingestion.py && \
python3 benchmarks/phase3_failover.py
```

### 2. Comparative suite

[`benchmarks/comparative_benchmark.py`](benchmarks/comparative_benchmark.py) runs ten
phases (speed, ingest, load, infrastructure, resilience) and writes
[`benchmarks/comparative_results.json`](benchmarks/comparative_results.json). Regenerate
the report with:

```bash
python3 benchmarks/comparative_benchmark.py
python3 benchmarks/generate_benchmark_report.py   # docs/reports/BENCHMARK_REPORT.md
```

### 3. Advanced KPI suite

[`benchmarks/advanced_kpi_suite.py`](benchmarks/advanced_kpi_suite.py) adds an SLO
scorecard, freshness, availability, error and security measurements. Regenerate the
report with:

```bash
python3 benchmarks/advanced_kpi_suite.py
python3 benchmarks/generate_advanced_kpi_report.py   # docs/reports/ADVANCED_KPI_REPORT.md
```

> Results describe a single host and a fixed topology. Re-measure after changing
> hardware, scaling out, or moving to a different storage backend.

## Testing

| Suite | Location | Requires live stack | Command |
|---|---|:---:|---|
| Functional (32 checks) | `tests/functional/test_stack.py` | Yes | `python3 tests/functional/test_stack.py` |
| Integration (artifacts/contracts) | `tests/integration/test_stage54b.py` | No | `python3 -m unittest tests/integration/test_stage54b.py` |

The functional suite covers:

- **Foundation:** containers, PostgreSQL databases, Docker network
- **Sources & CDC:** SQL Server, Debezium, Kafka topics, a live CDC event, Schema Registry
- **Storage:** Ceph health and buckets, S3 round-trip, ClickHouse queries, I/O and cold-tier policy
- **Processing:** Iceberg REST, Spark → Iceberg, Trino reads and OPA enforcement
- **Serving:** StarRocks FE/BE
- **Consumers:** Airflow, Superset, MLflow, JupyterHub
- **Ops:** Keycloak, Vault, OPA, Prometheus, Loki, Grafana, OpenMetadata, HAProxy

It writes `tests/functional_results.json`. See [`tests/README.md`](tests/README.md) for
details.

## Research Evidence

Stages 5.3 through 5.5 are preserved under [`evidence/`](evidence/) with implementations,
raw measurements, manifests, checksums and reproduction notes.

| Stage | Focus | Location |
|---|---|---|
| 5.3 | Contract enforcement and publication boundary | `evidence/stages/contract_stage53/` |
| 5.3.B | Cross-tier consistency and quarantine replay | `evidence/stages/contract_stage53b/` |
| 5.4.A–D | Live validation, reconciliation/retention and interoperability | `evidence/stages/stage54_live/` |
| 5.5 | Controlled B1/B2/B3 pilot and query microbenchmarks | `evidence/stages/stage55_controlled_benchmark/` |
| Final export | Sanitized evidence inventory and limitations | `evidence/stages/final_evidence_export/` |

**Stage 5.5 at a glance:** 3 configurations × 2 dataset sizes × 3 concurrency levels ×
5 repetitions = 90 measured runs across 18 conditions, plus 900 query-microbenchmark
observations. The pilot is a **shared-environment observational benchmark**, not a
resource-normalized comparison; see
[`docs/reports/LIMITATIONS.md`](docs/reports/LIMITATIONS.md) and
[`evidence/README.md`](evidence/README.md).

Shipped archives live in [`evidence/archives/`](evidence/archives/); the final sanitized
export contains 4,201 files and 4,200 SHA-256 entries.

## Operations

- **Status & logs:** `./lakehouse.sh status`, `./lakehouse.sh logs [service]`
- **Backup:** PostgreSQL dumps + named-volume archives + upload to `s3://lake-backups`
  (`./lakehouse.sh backup`).
- **Restore:** `./lakehouse.sh restore <timestamp>` (see
  [`docs/runbook.md`](docs/runbook.md)).
- **Reset:** `./lakehouse.sh reset` removes containers and volumes.
- **Edge routing:** HAProxy routes `*.lakehouse.local`; add the entries with
  `./lakehouse.sh hosts` (needs sudo once).
- **High availability:** `./lakehouse.sh up ops-ha` adds Keepalived; it is only
  meaningful with a second host.
- **Disaster recovery:** the runbook covers a full rebuild from backups.

## Troubleshooting

| Symptom | First checks |
|---|---|
| A container exits immediately | `./lakehouse.sh logs <service>`; verify `.env` exists and `init` rendered configs |
| `bootstrap-ceph` hangs | Ceph needs time after `up storage`; check `ceph health` and the MON/MGR logs |
| Debezium connector fails | SQL Server CDC must be enabled (`seed-mssql`); inspect the Connect REST status |
| Trino cannot read Iceberg | Confirm the REST catalog is healthy and the S3 keys were rendered |
| StarRocks has no backend | Run `./lakehouse.sh starrocks-add-be` and wait for `Alive: true` |
| Port already in use | Change the `*_HOST_PORT` value in `.env` and re-run `up` |
| Smoke test fails on one layer | The functional suite names the failing check; start that phase and re-run |

The full matrix, SSO wiring, Vault usage, StarRocks materialized views and DR steps are
in [`docs/runbook.md`](docs/runbook.md).

## 📚 Documentation

| Document | Contents |
|---|---|
| [`docs/architecture.md`](docs/architecture.md) | Layer map, buckets, catalog wiring and integration contract per service |
| [`docs/runbook.md`](docs/runbook.md) | Daily operations, first-boot order, troubleshooting, SSO, Vault, governance, DR |
| [`docs/REPO_MAP.md`](docs/REPO_MAP.md) | File-by-file classification of the repository |
| [`docs/reports/BENCHMARK_REPORT.md`](docs/reports/BENCHMARK_REPORT.md) | Comparative benchmark and verification report |
| [`docs/reports/ADVANCED_KPI_REPORT.md`](docs/reports/ADVANCED_KPI_REPORT.md) | Advanced system-design KPI report |
| [`docs/reports/EXPERIMENT_REPORT.md`](docs/reports/EXPERIMENT_REPORT.md) | Stage 5.4 contract-validation experiment report |
| [`docs/reports/LIMITATIONS.md`](docs/reports/LIMITATIONS.md) | Scope and limitations of the evaluation |
| [`docs/reports/REPRODUCIBILITY.md`](docs/reports/REPRODUCIBILITY.md) | Reproduction commands for Stage 5.4.B |
| [`evidence/README.md`](evidence/README.md) | Guide to the evidence tree |
| [`tests/README.md`](tests/README.md) | How to run each test suite |

## Limitations

- **Single host.** Kafka, ClickHouse, StarRocks, Ceph and Spark are single-node; the
  results and failure modes describe this topology, not a distributed deployment.
- **Reference, not production-hardened.** The stack demonstrates the integration
  patterns; it does not include multi-AZ storage, TLS everywhere, or capacity planning.
- **Benchmarks are empirical.** They use synthetic data and fixed hardware; re-measure
  before making capacity or vendor decisions.
- **Research stages are observational.** Stage 5.5 did not equalize engine-level
  resources; treat cross-configuration differences as descriptive, not causal.
- **No license is declared in this repository.** Add a `LICENSE` file before
  redistributing or reusing the code.

---

<p align="center">
  Built as a reproducible local reference for the modern open lakehouse.
</p>
