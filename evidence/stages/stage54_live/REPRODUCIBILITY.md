# Stage 5.4.B — Reproducibility

Implementation: stage54b-live-v1.0.0. Python standard library plus installed
`clickhouse_connect`, `trino`, `s3fs` and `requests`; Spark runs inside the deployed
Spark master via `spark-submit`.

 prerequisites are in `manifests/environment.correctness.json` and
`manifests/environment.performance.json`. Inputs are deterministic synthetic workloads;
the independent oracle is `contract_validation/oracle/live_stage54b_oracle.json`.

Command order:

```bash
python3 contract_validation/run_experiment.py
python3 contract_validation/build_reports.py
python3 -m unittest -v tests/test_stage54b.py
```

Every run uses a unique Kafka topic, Iceberg namespace, Ceph bucket and ClickHouse
database. Cleanup return codes are in `results/raw/<run_id>/cleanup.json`.
No production service was restarted or reconfigured. No credential value is written
to this package.
