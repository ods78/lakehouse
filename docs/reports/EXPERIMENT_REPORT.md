# Stage 5.4.B — Distributed Contract Validation, Quarantine and Replay

> Generated 2026-12-05T05:10:26.943774+00:00 · 9 live outcomes · 0 failed · stop condition honored (no later benchmarks)

## Scope note

The incoming prompt was truncated at its start. Earlier requirements (C0/C1/C2 live
validation, contract reuse, dataset integrity and Q0/Q1 comparison) were inferred from
Stage 5.3.B and the visible portion of the Stage 5.4.B instructions. Everything reported
below was executed against real services in run-specific isolated resources.

## Implemented path

Synthetic events were produced to an isolated Kafka topic with real console producers.
A real `spark-submit` job read those events, applied the reused Stage 5.3.B contract engine
(structural, semantic, dataset, identity and replay rules), committed four Iceberg tables
(events, quarantine, replay_ledger, case_dispositions) through the REST catalog, and emitted
full normalized outputs and snapshot identifiers. An independent ClickHouse client wrote the
serving representation; Trino independently read the committed Iceberg table. Ceph objects
referenced by Iceberg metadata were verified read-only. Every case was accounted for as
accepted, rejected, quarantined or superseded.

## Results

| Group / config | Cases | Dispositions | Checks |
|---|---|---|---|
| diagnostic / C0 | 40 | {'accepted': 40} | PASS |
| diagnostic / C1 | 40 | {'accepted': 27, 'quarantined': 12, 'superseded': 1} | PASS |
| diagnostic / C2 | 40 | {'accepted': 13, 'quarantined': 27} | PASS |
| integrity / Q0 | - | accepted=0, rejected_or_quarantined=10 | PASS |
| integrity / Q1 | - | accepted=6, rejected_or_quarantined=4 | PASS |
| replay / initial | - | final rows=3 | PASS |
| replay / corrections | - | final rows=5 | PASS |
| replay / out_of_order | - | final rows=5 | PASS |
| replay / invalid_correction | - | final rows=5 | PASS |

Total: 9 passed, 0 failed, 0 blocked, 0 unsupported in this phase, 0 unexecuted among the requested Stage 5.4.B experiments.

### Integrity-aware selective quarantine

Q0 accepted 0 cases (whole batch rejected).
Q1 accepted 6 cases and quarantined only
the unbalanced transaction group and the semantically invalid records. Independent valid
records proceeded under Q1 only because the applicable integrity requirements permitted
partial acceptance; the dependent group was never partially published.

### Corrected replay

Four replay phases used one isolated topic and namespace. Final values {'e900301': 150, 'e900302': 250, 'e900303': 350, 'e900304': 200, 'e900306': 400} matched the independent oracle with multiplicities {'e900301': 1, 'e900302': 1, 'e900303': 1, 'e900304': 1, 'e900306': 1}. Repeated identical corrections were ignored idempotently,
an older correction arriving after a newer one was ignored as out-of-order, and corrections
that remained invalid were quarantined. The durable replay ledger is in Iceberg and in
the raw artifacts.

### Analytical outputs

Full (not five-row) normalized result sets were read from Trino and ClickHouse and compared
against the oracle-derived expectations. Iceberg snapshot IDs were captured in both Spark
and Trino observations. Kafka records include real partition and offset metadata. Ceph
verification used the Iceberg REST catalog's own metadata location.

### Timing

Monotonic durations for Spark startup, Kafka read, validation, persistent write, serving
write/read and Trino verification are recorded per run. These are pilot correctness
measurements only; no equal resource allocation, replication count or statistical
performance improvement is claimed.

### Registry runtime status

Runtime serialization is plain JSON on Kafka; there is no Schema Registry serializer or
subject lookup on the live validation path. Compatibility was verified separately in
Stage 5.4.A SM-02 and is not represented as runtime registry enforcement.

## Stop condition

Retention tests, distributed failure injection, large-scale performance benchmarks and
B1–B3 comparisons were not executed.

## Reproduction

```bash
cd ~/Dockers/LakeHouse/evidence/stages/stage54_live
python3 contract_validation/run_experiment.py
python3 contract_validation/build_reports.py
python3 -m unittest -v tests/test_stage54b.py
```

## Conclusion

The distributed contract validation, quarantine and replay experiments executed against
real services and matched independently declared expectations. This is a correctness
pilot, not a statistical or production-readiness validation.
