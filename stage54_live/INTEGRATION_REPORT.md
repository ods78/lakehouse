# Stage 5.4.A — Live Integration Report

> Generated 2026-12-02T07:51:06.270778+00:00 · implementation `stage54a-live-v1.0.0` · run `s54a1202074809`

## 1. Objective and scope

Execute real service integration smoke tests for the isolated research phase
SM-01 through SM-08. Every operation below was performed against a live deployed
service using isolated synthetic resources. No local JSONL file was substituted for a
service operation; local files only staged inputs and captured observations. No
production service was modified or restarted, and no benchmark phase was executed.

## 2. Preserved and reused artifacts

Existing Stage 5.3.A, Stage 5.3.B, benchmark, functional and KPI artifacts were left
unchanged. Validation logic and the contract specification were reused from
`contract_stage53b/`; the supplied synthetic fixture and independent oracle were reused
from `contract_benchmark_kit/`. The oracle was used only to compute an expected valid
count, never inside validation or adapter decision-making.

## 3. Results

| Test | Status | Evidence summary |
|---|---|---|
| SM-01 | passed | topic=stage54a.s54a1202074809.events, produced=40, consumed=40 |
| SM-02 | passed | subject=stage54a.s54a1202074809.value, global=BACKWARD, compatible=True, incompatible=False |
| SM-03 | passed | validated rows=8, expected=8 |
| SM-04 | passed | table=lakehouse.stage54a_s54a1202074809.events, snapshots=1 |
| SM-05 | passed | bucket=stage54a-s54a1202074809, bytes_match=True |
| SM-06 | passed | inserted=8, retrieved=8 |
| SM-07 | passed | retrieved=8, expected=8, snapshots=1 |
| SM-08 | unsupported | No Iceberg external catalog is registered in the deployed StarRocks FE. |

Totals: **7 passed, 0 failed, 0 blocked, 1 unsupported.**

### SM-01 Kafka
Created an isolated topic, produced the synthetic event payloads with the real console
producer, and consumed them from the beginning with the real console consumer. Consumed
payloads were compared element-wise with the produced payloads.

### SM-02 Schema Registry
Used the deployed Confluent Schema Registry (not Apicurio). Global compatibility was read
as BACKWARD; an isolated subject was registered; a backward-compatible evolution was
accepted and a type-changing evolution was rejected by the compatibility endpoint; the
subject was deleted afterwards.

### SM-03 / SM-04 Spark and Iceberg
A real `spark-submit` job read the isolated Kafka topic, applied the reused Stage 5.3.B
contract validation to each record, committed only validated rows to an isolated Iceberg
table through the REST catalog, and verified the commit by reading the table count and
its snapshot metadata back from Iceberg.

### SM-05 Ceph
An isolated S3 bucket was created on the Ceph RGW endpoint; a synthetic object was put,
checked for existence, read back byte-for-byte, compared, and deleted.

### SM-06 ClickHouse
An isolated ClickHouse database and table were created; validated synthetic rows were
inserted and independently retrieved with SELECT; the isolated database was dropped.

### SM-07 Trino
Trino queried the committed Iceberg table through the same REST catalog using a read-only
SELECT identity. The retrieved count and snapshot visibility were compared to the Spark
commit and the independent expected valid count.

### SM-08 StarRocks
A read-only catalog listing showed only `default_catalog`; no Iceberg external catalog
is registered in the deployed FE. Creating one would modify production configuration, so
this case is reported as **unsupported**, not failed and not passed.

## 4. Negative findings and preservation

Earlier debugging iterations of this phase produced failed or blocked cases (Kafka stdin
not attached, PySpark `toDF` signature, Trino snapshot table naming). Those raw results
remain under `results/raw/` and are not overwritten. They are not presented as successful
observations. SM-08 is an unsupported capability, not a passing result.

## 5. Safety and cleanup

Only isolated resources named with the run ID were created. The Kafka topic, Schema
Registry subject, Iceberg table and namespace, Ceph bucket, ClickHouse database and Spark
temporary files were removed after the run; cleanup return codes are recorded in
`results/raw/<run_id>/cleanup.json`. No credential value appears in this package.

## 6. Reproduction

```bash
cd ~/Dockers/LakeHouse/stage54_live
python3 scripts/run_smoke.py
python3 scripts/build_reports.py
python3 -m unittest -v tests/test_adapters.py
```

## 7. Conclusion

Seven of eight smoke tests passed against real services; StarRocks external Iceberg
catalog access is unsupported in the current deployment. This establishes service-level
integration readiness for the isolated research path only. It is not a benchmark result,
not a statistical validation, and not evidence that any production publication path changed.
