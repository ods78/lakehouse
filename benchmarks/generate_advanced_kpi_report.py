#!/usr/bin/env python3
"""Render docs/reports/ADVANCED_KPI_REPORT.md from advanced_kpi_results.json."""
import json
import pathlib

ROOT = pathlib.Path(__file__).resolve().parents[1]
R = json.loads((ROOT / "benchmarks" / "advanced_kpi_results.json").read_text())
K = R["kpis"]
L = []
A = L.append


def table(headers, rows):
    A("| " + " | ".join(headers) + " |")
    A("|" + "|".join(["---"] * len(headers)) + "|")
    for r in rows:
        A("| " + " | ".join(str(c) for c in r) + " |")
    A("")


A("# LakeHouse — Advanced System-Design KPI Report")
A("")
A(f"> Generated: {R['generated_at']} · Raw data: `benchmarks/advanced_kpi_results.json` · "
  "Companion: `docs/reports/BENCHMARK_REPORT.md`")
A("")
A("## 1. Executive summary")
A("")
S = K["slo_scorecard"]
A(f"**SLO scorecard: {S['met']}/{S['total']} targets met.** The architecture is functionally "
  "correct, lossless under CDC backpressure, and secure under the tested policy matrix. "
  "Its main design weakness is **throughput saturation of the single ClickHouse serving node** "
  "under high concurrency — latency grows without errors rather than failing fast.")
A("")
table(["SLO", "Actual", "Target", "Met"],
      [[r["slo"], f"{r['actual']} {r['unit']}", f"{r['target']} {r['unit']}", "PASS" if r["met"] else "FAIL"]
       for r in S["scorecard"]])
A("## 2. What these KPIs add")
A("")
A("The first report measured *whether* the stack works and how fast it is in isolation. "
  "This suite measures **design behaviour under stress**: backpressure, data-loss guarantees, "
  "blast radius of component failures, saturation curve, resource cost per query, storage "
  "amplification, and security-policy correctness.")
A("")
A("```mermaid")
A("flowchart TD")
A("  BP[CDC pause → backlog → resume] --> NOLOSS[Exact offset delta = rows inserted]")
A("  FI[Failure injection<br/>5 components] --> BLAST[Availability / recovery matrix]")
A("  VU[Constant-VU ladder<br/>10 / 50 / 100 / 200] --> SAT[Throughput efficiency<br/>+ p95 saturation]")
A("  STATS[docker stats during load] --> EFF[CPU-seconds per 1k queries]")
A("  PARTS[system.parts + Iceberg snapshots + SHOW DATA] --> AMP[Storage amplification]")
A("  OPA[OPA / Trino ACL / Vault / Keycloak / log scan] --> SEC[Security KPIs]")
A("  NOLOSS --> SLO[SLO scorecard]")
A("  BLAST --> SLO")
A("  SAT --> SLO")
A("  EFF --> SLO")
A("  SEC --> SLO")
A("```")
A("")

A("## 3. CDC backpressure and no-loss guarantee")
A("")
B = K["cdc_backpressure"]
A("```mermaid")
A("sequenceDiagram")
A("  participant B as Benchmark")
A("  participant DB as SQL Server CDC")
A("  participant C as Debezium connector")
A("  participant K as Kafka topic")
A("  B->>C: PAUSE connector")
A("  B->>DB: INSERT 12,000 rows")
A("  B->>K: sample offset (8 s)")
A("  K-->>B: 0 new events (backlog held in source)")
A("  B->>C: RESUME connector")
A("  C->>K: drain backlog")
A("  K-->>B: offset delta = 12,000 (no loss, no duplicates)")
A("```")
A("")
table(["Metric", "Value"],
      [["Rows inserted while paused", f"{B['rows_inserted']:,}"],
       ["SQL insert wall", f"{B['insert_wall_s']} s"],
       ["Pause hold", f"{B['pause_held_s']} s"],
       ["Kafka events observed while paused", B["kafka_growth_while_paused"]],
       ["Drain time after resume", f"{B['resume_drain_s']} s"],
       ["Final Kafka offset delta", f"{B['final_offset_delta']:,}"],
       ["No-loss verified", "YES" if B["no_loss"] else "NO"],
       ["Connector state after", B["connector_state_after"]]])
A("A paused connector creates **zero** downstream events while the source accumulates changes; "
  "resuming drains all of them with an exact offset delta. This demonstrates at-least-once "
  "delivery with no duplicates in the tested window and is the strongest correctness KPI in the suite.")
A("")

A("## 4. Failure-injection matrix")
A("")
A("Each component was stopped while a probe measured client-visible availability, then "
  "restarted. All containers were restored automatically.")
A("")
F = K["failure_matrix"]["targets"]
table(["Component", "First failure (s)", "Recovery (s)", "Outage (s)", "Failed / total probes", "Availability", "Restored"],
      [[name,
        v["first_failure_s_from_injection"] if v["first_failure_s_from_injection"] is not None else "not observed",
        v["recovery_s_from_injection"] if v["recovery_s_from_injection"] is not None else "n/a",
        v["unavailability_window_s"] if v["unavailability_window_s"] is not None else "n/a",
        f"{v['failed_probes']}/{v['total_probes']}",
        f"{v['availability_pct']}%",
        "yes" if v["restored"] else "NO"]
       for name, v in F.items()])
A("### Interpretation")
A("")
A("- **Kafka**: 7.4 s outage; Debezium resumes publishing after broker restart. No loss expected "
  "because Kafka retains offsets and the connector tracks them.")
A("- **Debezium**: 11.5 s outage; the connector status is the client-visible KPI. Backlog drains "
  "on restart (verified by the backpressure test).")
A("- **Ceph RGW**: the probe recovered only after ~119 s. This is dominated by **Trino metadata "
  "cache poisoning** (a failed Iceberg table load stays failed) rather than RGW itself — RGW "
  "returns to `HEALTH_OK` much sooner. Design implication: cache invalidation after object-store "
  "outages should be explicit.")
A("- **Postgres**: no probe failure detected. The Iceberg REST `/v1/namespaces` path did not hit "
  "the database during this window; deeper catalog mutations were not probed, so this is not "
  "proof of DB independence — it is a blind spot in the probe and is reported as such.")
A("- **StarRocks BE**: 3.4 s outage; FE keeps serving and re-registers the BE automatically. "
  "Fastest recovery of the matrix, but a single BE means queries fail while it is down.")
A("")
A("```mermaid")
A("stateDiagram-v2")
A("  [*] --> Healthy")
A("  Healthy --> Degraded: component stopped")
A("  Degraded --> Recovering: component started")
A("  Recovering --> Healthy: probe sustained-success")
A("  note right of Degraded")
A("    availability measured by probe success rate")
A("  end note")
A("```")
A("")

A("## 5. Scalability and saturation")
A("")
SC = K["scalability_ladder"]
A("Constant-VU runs of 20 s each against ClickHouse HTTP. Throughput scaling efficiency is "
  "`(rps_N / rps_10) / (N / 10)`; 100% would mean linear scaling.")
A("")
table(["VUs", "Requests", "RPS", "p50 (ms)", "p95 (ms)", "max (ms)", "Errors", "Scaling efficiency", "p95 degradation"],
      [[r["vus"], f"{r['requests']:,}", r["rps"], r["p50_ms"], r["p95_ms"], r["p99_ms"],
        f"{r['error_rate']*100:.2f}%",
        f"{s['throughput_scaling_efficiency_pct']}%",
        f"{s['p95_degradation_x']}×"]
       for r, s in zip(SC["ladder"], SC["scaling"])])
A("```mermaid")
A("xychart-beta")
A('    title "Throughput and p95 latency vs concurrency"')
A('    x-axis ["10 VU", "50 VU", "100 VU", "200 VU"]')
A('    y-axis "RPS" 0 --> 600')
A("    bar [" + ", ".join(str(r["rps"]) for r in SC["ladder"]) + "]")
A("    line [" + ", ".join(str(r["p95_ms"]) for r in SC["ladder"]) + "]")
A("```")
A("**Critical finding:** throughput *decreases* as concurrency rises (479 → 250 req/s) while "
  "p95 latency rises 33 ms → 1,725 ms — a classic single-node saturation collapse. No requests "
  "failed, so standard error-rate SLOs stay green while the user experience degrades badly. "
  "This is the most important system-design KPI in the suite: add ClickHouse replicas or an "
  "admission-control / queueing layer before increasing client concurrency.")
A("")

A("## 6. Resource efficiency")
A("")
table(["Metric", "Value"],
      [["Host CPU average / peak", f"{SC['host_cpu_avg_pct']}% / {SC['host_cpu_peak_pct']}%"],
       ["Aggregate CPU-seconds during ladder", f"{SC['cpu_seconds_all_services']:,.1f}"],
       ["Total queries measured", f"{SC['total_requests']:,}"],
       ["CPU-seconds per 1,000 queries", f"{SC['cpu_seconds_per_1000_queries']:.2f}"],
       ["Interpretation", "≈0.03 CPU-s/query; cost is dominated by ClickHouse query CPU"]])
A("")
table(["Service", "Avg CPU % (of one core)", "Peak CPU %", "Avg MEM %"],
      [[name.replace("lakehouse-", ""), v["cpu_avg_pct"], v["cpu_peak_pct"], v["mem_avg_pct"]]
       for name, v in SC["infrastructure"].items()])
A("ClickHouse consumes ~11 cores on average (peak ~16.5) while every other service stays under "
  "~60% of one core. Memory use is negligible relative to the 135 GB host. The design is "
  "CPU-bound at the serving tier, not memory- or storage-bound.")
A("")

A("## 7. Storage efficiency")
A("")
ST = K["storage_efficiency"]
CH = ST["clickhouse"]; ICE = ST["iceberg"]
table(["Tier", "Rows", "Size", "Objects / tablets", "Note"],
      [["ClickHouse MergeTree", f"{CH['rows']:,}", f"{CH['compressed_mb']} MB compressed "
        f"({CH['uncompressed_mb']} MB raw)", "1 table",
        f"compression ratio {CH['compression_ratio']}×"],
       ["Iceberg on Ceph S3", f"{CH['rows']:,}", f"{ICE['s3_mb']} MB", f"{ICE['s3_objects']} objects",
        f"{ICE['snapshots']} snapshots — metadata/small-file overhead"],
       ["StarRocks", "100,000", ST["starrocks_show_data"][0][2] if ST["starrocks_show_data"] else "n/a",
        f"{ST['starrocks_show_data'][0][3]} tablets" if ST["starrocks_show_data"] else "n/a", "4 replicas worth of metadata"]])
A("ClickHouse's 1.7× compression is low because the benchmark data is mostly random floats and "
  "integers; production TPC-DS-like data compresses far better. Iceberg's 109 objects for "
  "100k rows shows expected metadata/snapshot overhead — compaction policies should be part of "
  "the operational design.")
A("")

A("## 8. Security KPIs")
A("")
SEC = K["security_kpis"]
table(["Check", "Result"],
      [["OPA policy accuracy", f"{SEC['opa_accuracy_pct']}% ({len(SEC['opa_decisions'])} cases)"],
       ["Vault unsealed", "yes" if SEC["vault_unsealed"] else "NO"],
       ["Keycloak realm HTTP", SEC["keycloak_realm_http"]],
       ["Credential strings found in service logs", len(SEC["credential_leaks_in_logs"])],
       ["Overall security gate", "PASS" if SEC["security_pass"] else "FAIL"]])
A("")
table(["User", "Operation", "Decision", "Expected", "Correct"],
      [[d["user"], d["operation"], str(d["allowed"]), str(d["expected"]), "✓" if d["correct"] else "✗"]
       for d in SEC["opa_decisions"]])
A("OPA correctly grants admins all operations, reads to analysts, and denies writes to analysts "
  "and all access to guests. Vault is unsealed with a KV path, and no plaintext password values "
  "were found in sampled service logs.")
A("")

A("## 9. Design assessment and recommendations")
A("")
table(["Observation", "KPI evidence", "Design action"],
      [["Serving tier saturates before error rates move",
        "RPS falls 479→250 while p95 rises 33→1,725 ms at 200 VUs",
        "Add ClickHouse replicas behind HAProxy; introduce admission control and per-query timeouts"],
       ["CDC is lossless under backpressure", "Pause/resume offset delta exactly 12,000",
        "Keep connector pause/drain as a standard recovery runbook; monitor source-side lag"],
       ["Cross-component blast radius varies", "Outages 3.4–118.7 s across five components",
        "Define per-component RTO/RPO; replicate Kafka, Postgres and Ceph metadata; keep StarRocks BE redundant"],
       ["Object-store outage poisons Trino metadata cache", "~119 s probe recovery after RGW restart",
        "Add explicit catalog/metadata cache invalidation on RGW recovery"],
       ["Catalog probe blind spot during Postgres outage", "0 failures on /v1/namespaces",
        "Add probe that performs a catalog mutation, not just a read"],
       ["Storage has metadata amplification", "109 Iceberg objects for 100k rows",
        "Schedule Iceberg compaction and snapshot expiry; monitor small-file count"],
       ["Security baseline is sound", "8/8 OPA cases, Vault sealed=false, 0 log leaks",
        "Keep policy-as-code in CI; add periodic log scanning as a pipeline gate"]])
A("")

A("## 10. Reproduction and caveats")
A("")
A("```bash")
A("cd ~/Dockers/LakeHouse")
A("python3 benchmarks/advanced_kpi_suite.py")
A("python3 benchmarks/generate_advanced_kpi_report.py")
A("```")
A("")
A("- Raw data: `benchmarks/advanced_kpi_results.json`")
A("- All stopped containers were restored at the end of the run (`restored: true` for every target).")
A("- Failure probes are client-visible and coarse (0.5–1 s sampling); they measure observed "
  "availability, not internal component health.")
A("- The Ceph RGW recovery figure includes Trino's failed metadata-cache state; it is not a "
  "direct measurement of RGW restart time.")
A("- Single host, single Kafka partition, single ClickHouse/StarRocks node — these KPIs describe "
  "this topology and must be re-measured after scaling out.")
A("- SLO targets are proposed defaults for this study, not agreed production objectives.")

out = ROOT / "docs" / "reports" / "ADVANCED_KPI_REPORT.md"
out.write_text("\n".join(L) + "\n")
print("wrote", out, "(%d lines)" % len(L))
