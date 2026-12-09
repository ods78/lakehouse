# LakeHouse Architecture — Comparative Benchmark & Verification Report

> Generated: 2026-12-01T12:48:54+00:00 · Evidence: `benchmarks/comparative_results.json` · Functional suite: `tests/functional_results.json`

## 1. Executive summary

A single-host Docker Compose lakehouse was exercised end to end. 32/32 functional checks passed.

| Dimension | Result | Interpretation |
|---|---|---|
| Functional coverage | 32/32 PASS | All layers work: CDC, S3, three query engines, consumers, ops |
| Query speed (geomean vs ClickHouse) | Trino 8.53× slower · StarRocks 1.95× slower | Local MergeTree hot tier wins; REST-catalog/object-store path costs latency |
| Cross-engine correctness | 5/5 queries identical fingerprints | Same canonical dataset produces identical results in all three engines |
| CDC ingest | 5269 events/s · first event 5.14s | 50,000 rows SQL Server → Debezium → Kafka in 9.49s |
| Concurrent load | 402 req/s · p95 293 ms · 0.00% errors | 28,155 requests, 10→50→100 VUs, zero failures |
| Availability under single-node CH restart | 69.144% by request · 9.01s outage | HAProxy returns clean 503s during restart; no wrong answers, but a visible outage window |

**Verdict:** the architecture is functionally complete and stable under the tested load. The hot tier (ClickHouse) is the clear latency winner; Trino/Iceberg is the flexible object-storage tier and should be used for cold/federated queries, not latency-critical serving.

## 2. Architecture and benchmark flow

```mermaid
flowchart LR
  MSSQL[SQL Server 2022<br/>CDC enabled] -->|Debezium 2.7.3| KFK[Kafka 3.9<br/>1 partition]
  KFK -->|JSON events| CH[(ClickHouse 24.8<br/>hot tier / MergeTree)]
  CSV[Canonical dataset<br/>100k / 10k / 2k rows] --> CH
  CSV -->|Spark 3.5| ICE[(Iceberg REST<br/>on Ceph S3)]
  CSV -->|Stream Load| SR[(StarRocks 3.3<br/>FE + BE)]
  ICE -->|Trino 476 + OPA| Q[Query latency<br/>+ correctness fingerprints]
  CH --> Q
  SR --> Q
  Q --> LOAD[k6 ramping load<br/>10 → 50 → 100 VUs]
  LOAD --> INFRA[docker stats<br/>+ host CPU sampling]
  KFK -->|offset sampling| CDC[CDC throughput timeline]
  LOAD --> FAILOVER[ClickHouse restart<br/>via HAProxy]
  FAILOVER --> REPORT[Metrics → JSON → this report]
```

### Test phases

| # | Phase | What is measured |
|---|---|---|
| 1 | Dataset generation | Deterministic seed-42 canonical dataset, written to all engines from identical CSVs |
| 2 | Load | CSV ingestion time and final row counts per engine |
| 3 | Query latency | 5 analytical SQL queries × 3 engines, 1 warmup + 5 measured runs; result fingerprints |
| 4 | CDC ingest | 50k-row SQL insert → Kafka offset timeline → first-event and completion latency |
| 5 | Bulk insert | ClickHouse direct INSERT throughput as a comparison baseline |
| 6 | Concurrent load | k6 ramping VUs against ClickHouse HTTP, p50/p95/max latency, error rate |
| 7 | Infrastructure | Per-container CPU%/MEM% and host CPU sampled during the k6 run |
| 8 | Storage | 8 MiB S3 PUT/GET throughput through the Ceph RGW endpoint |
| 9 | Resilience | Continuous load through HAProxy while ClickHouse is restarted |

## 3. Test environment

| Property | Value |
|---|---|
| Host OS / kernel | Linux 6.8.0-138-generic (x86_64) |
| CPU | Intel(R) Xeon(R) Platinum 8380 CPU @ 2.30GHz — 32 logical CPUs |
| Memory | 135.1 GB reported |
| Persistent disk | 537 GB |
| Docker / Compose | 29.10.0 / v5.8.0 |
| Dataset | 100,000 lineorder · 10,000 customer · 2,000 product rows (seed 42) |
| Engine versions | ClickHouse 24.8.4.13 · Trino 476 · StarRocks 3.3.7 · Debezium 2.7.3.Final · Spark 3.5.1 · Kafka 3.9 |

## 4. Query latency — engine comparison

Median latency in seconds (1 warmup + 5 measured iterations). Row counts and SHA-256 result fingerprints verify that all engines return the same answer.

| Query | Engine | Median (s) | p95 (s) | Rows | Fingerprint | Match |
|---|---|---|---|---|---|---|
| Q1 agg year | clickhouse | 0.0189 | 0.0501 | 5 | 504a75478cd89693 | ✓ |
| Q1 agg year | starrocks | 0.0376 | 0.0404 | 5 | 504a75478cd89693 | ✓ |
| Q1 agg year | trino | 0.1364 | 0.1403 | 5 | 504a75478cd89693 | ✓ |
| Q2 join region | clickhouse | 0.0292 | 0.0353 | 4 | cb0135a2454a661a | ✓ |
| Q2 join region | starrocks | 0.0548 | 0.0575 | 4 | cb0135a2454a661a | ✓ |
| Q2 join region | trino | 0.2667 | 0.2819 | 4 | cb0135a2454a661a | ✓ |
| Q3 three join | clickhouse | 0.0379 | 0.0477 | 32 | 0f383aa9f371c9a8 | ✓ |
| Q3 three join | starrocks | 0.0724 | 0.0780 | 32 | 0f383aa9f371c9a8 | ✓ |
| Q3 three join | trino | 0.3420 | 0.3467 | 32 | 0f383aa9f371c9a8 | ✓ |
| Q4 window topn | clickhouse | 0.0449 | 0.0784 | 12 | a5b505df72fe5e3d | ✓ |
| Q4 window topn | starrocks | 0.0718 | 0.0801 | 12 | a5b505df72fe5e3d | ✓ |
| Q4 window topn | trino | 0.2827 | 0.3111 | 12 | a5b505df72fe5e3d | ✓ |
| Q5 distinct segment | clickhouse | 0.0264 | 0.0718 | 5 | cd8ea8bf0184223e | ✓ |
| Q5 distinct segment | starrocks | 0.0652 | 0.0690 | 5 | cd8ea8bf0184223e | ✓ |
| Q5 distinct segment | trino | 0.3180 | 0.3236 | 5 | cd8ea8bf0184223e | ✓ |

### Speedup relative to ClickHouse

| Query | ClickHouse | StarRocks | Trino | Trino / CH | StarRocks / CH |
|---|---|---|---|---|---|
| Q1 agg year | 0.0189s | 0.0376s | 0.1364s | 7.2× | 2.0× |
| Q2 join region | 0.0292s | 0.0548s | 0.2667s | 9.1× | 1.9× |
| Q3 three join | 0.0379s | 0.0724s | 0.3420s | 9.0× | 1.9× |
| Q4 window topn | 0.0449s | 0.0718s | 0.2827s | 6.3× | 1.6× |
| Q5 distinct segment | 0.0264s | 0.0652s | 0.3180s | 12.0× | 2.5× |

**Geometric-mean slowdown vs ClickHouse:** Trino **8.53×**, StarRocks **1.95×**. ClickHouse's columnar MergeTree keeps data local, while Trino must resolve the Iceberg REST catalog and read Parquet from Ceph S3 on every query. StarRocks sits between them: local BE storage but a MySQL-protocol and distributed-planning overhead.

```mermaid
xychart-beta
    title "Median query latency by engine (seconds)"
    x-axis ["Q1 agg", "Q2 join", "Q3 3-join", "Q4 window", "Q5 distinct"]
    y-axis "seconds" 0 --> 0.45
    bar [0.019, 0.029, 0.038, 0.045, 0.026]
    bar [0.038, 0.055, 0.072, 0.072, 0.065]
    bar [0.136, 0.267, 0.342, 0.283, 0.318]
```

## 5. Load and bulk ingestion

| Engine | lineorder (s) | customer (s) | product (s) | Rows verified |
|---|---|---|---|---|
| Clickhouse | 0.29 | 0.21 | 0.20 | 112,000 |
| Iceberg | 5.99 | 0.59 | 0.42 | 112,000 |
| Starrocks | 0.86 | 0.74 | 0.73 | 112,000 |

ClickHouse direct bulk insert: **100,000 rows in 0.03 s (3,070,135 rows/s)** — the ceiling for local MergeTree ingestion, far above the CDC path measured next.

## 6. CDC pipeline performance

```mermaid
sequenceDiagram
  participant C as Client / benchmark
  participant M as SQL Server (CDC)
  participant D as Debezium 2.7.3
  participant K as Kafka 3.9 (1 partition)
  C->>M: INSERT 50,000 rows
  M-->>C: insert wall 0.76 s
  M->>D: CDC capture (5 s poll)
  D->>K: JSON events (batch 2000 / poll 500 ms)
  K-->>C: first event observed
  Note over C,K: offsets sampled every 2 s until all 50,000 events land
```

| Metric | Value |
|---|---|
| Rows inserted | 50,000 |
| SQL Server insert wall | 0.76 s |
| First Kafka event observed | 5.14 s |
| All events in Kafka | 9.49 s |
| Effective event throughput | 5,269 events/s |
| Kafka offset delta | 50,000 |
| Settings | Debezium 2.7.3 defaults (batch 2000, poll 500ms); MSSQL CDC capture 5s; Kafka 1 partition |

The client-side SQL insert is effectively instantaneous; the pipeline is dominated by Debezium's 500 ms polling + 2000-row batch size, the SQL Server CDC capture job's 5 s poll, and the single Kafka partition. This is a config-bound throughput, not a CPU-bound one.

## 7. Concurrent load and infrastructure

k6 ramping-VU test: 0→10 VUs (20 s), →50 VUs (20 s), →100 VUs (20 s), →0 (10 s). Query: aggregation over 100k-row `benchcmp.lineorder` via ClickHouse HTTP.

| Metric | Value |
|---|---|
| Requests | 28,155 |
| Throughput | 402.1 req/s |
| Median latency | 42.7 ms |
| p95 latency | 293.4 ms |
| Max latency | 916.0 ms |
| Error rate | 0.00% |
| Failed checks | 0 |
| Host CPU (avg / peak) | 40.5% / 49.0% |

### Per-container resource utilization during load

Docker CPU% is reported across all 32 logical CPUs, so values above 100% indicate multi-core usage (1,000% ≈ 10 cores).

| Container | Avg CPU % | Peak CPU % | Avg MEM % | Samples |
|---|---|---|---|---|
| clickhouse | 1110.5 | 1659.9 | 1.1 | 14 |
| kafka | 33.3 | 241.6 | 0.8 | 14 |
| debezium | 2.4 | 11.7 | 0.6 | 14 |
| ceph-osd | 0.5 | 1.0 | 0.1 | 14 |
| ceph-rgw | 0.4 | 1.6 | 0.1 | 14 |
| trino | 7.6 | 21.5 | 1.7 | 14 |
| spark-master | 0.9 | 8.6 | 0.3 | 14 |
| postgres | 3.6 | 12.3 | 0.1 | 14 |

ClickHouse absorbs almost all query load (~10 cores at peak) while Kafka, Trino and Postgres stay near idle. No container approaches a CPU or memory limit — the batch workload is CPU-bound on the serving engine, not infrastructure-bound.

## 8. Storage throughput

| Operation | Object | Wall time | Effective MiB/s | Status |
|---|---|---|---|---|
| PUT | 8 MiB | 2.24 s | 3.57 | OK |
| GET | 8 MiB | 1.96 s | 4.07 | OK |

These figures include a fresh CLI container start (~2 s) and therefore understate the steady-state transfer rate; the CLI itself reports ~60 MiB/s for the PUT. S3 uses the Ceph RGW endpoint (`http://ceph-rgw:8080`) with path-style access.

## 9. Resilience — ClickHouse restart under load

```mermaid
sequenceDiagram
  participant CL as 6 HTTP workers
  participant HP as HAProxy :10080
  participant CH as ClickHouse
  CL->>HP: continuous queries (15 s baseline)
  HP->>CH: backend be_clickhouse
  Note over CH: docker restart (single node)
  CH--xHP: 503 during restart
  HP--xCL: 3,454 failed / 11,194 total
  CH->>HP: healthy again after 9.01 s
  HP->>CL: sustained success window
```

| Metric | Value |
|---|---|
| Concurrency | 6 |
| Total requests | 11,194 |
| Failed requests | 3,454 ({'TimeoutError: timed out': 12, 'http_503': 3442}) |
| Availability during test (by request count) | 69.144% |
| Unavailability window | 9.01 s |
| Recovery (sustained) | 24.09 s from test start |
| Healthy latency median / p95 | 22.3 / 47.3 ms |

Availability above is request-count based: six workers keep issuing requests during the outage, so a 9-second window produces many failed requests and depresses the percentage. All failures were clean HTTP 503s (plus a few client timeouts) — no incorrect results were served, and latency returned to the healthy baseline immediately after recovery.

## 10. Findings and recommendations

| Finding | Evidence | Recommendation |
|---|---|---|
| Hot tier dominates latency | ClickHouse 8.53× faster than Trino (geomean) | Serve latency-sensitive dashboards from ClickHouse; keep Iceberg/Trino for federated and cold data |
| CDC is configuration-bound | 5,269 events/s vs 3,070,135 direct rows/s | Raise Debezium max.batch.size, lower poll interval, and add Kafka partitions for higher ingest rates |
| Single-node serving tier is the availability gap | 9.01 s outage on restart | Add a second ClickHouse replica + a real HAProxy server pool, or accept the brief 503 window |
| Monitoring has blind spots | 3/7 Prometheus targets down (trino, ceph-rgw, openmetadata) | Expose /metrics via exporters or point scrapes at real metric endpoints |
| Bulk CSV load into Iceberg is slower | 6.0s vs 0.3s | Use Parquet + Spark for routine ingestion; CSV is only for portability of this benchmark |
| Load headroom is large | 402 req/s at 100 VUs, 0 errors, ~10 cores peak | Headroom exists for more concurrency; re-test with 200+ VUs before capacity planning |

## 11. Reproduction and raw data

```bash
cd ~/Dockers/LakeHouse
python3 tests/functional/test_stack.py                 # 32 functional checks
python3 benchmarks/comparative_benchmark.py      # all 10 benchmark phases
python3 benchmarks/generate_benchmark_report.py  # regenerate this document
```

- Raw metrics: `benchmarks/comparative_results.json`
- Functional results: `tests/functional_results.json`
- Environment evidence: `evidence/environment/lakehouse_environment_kit/environment.current.json` and `evidence/environment/lakehouse_environment_kit/evidence/current-env-01/`
- Benchmark job scripts: `benchmarks/comparative_benchmark.py`, `benchmarks/phase3_failover.py`

### Limitations

- Single host, single Kafka partition, single ClickHouse/StarRocks FE+BE — results describe this topology, not a distributed deployment.
- 100k-row canonical dataset isolates engine behaviour; production-scale joins and skew were not evaluated here.
- S3 throughput wall times include CLI container startup; steady-state rates are higher.
- These are performance measurements, not the historical benchmark environment described by `environment.partial.json`.
