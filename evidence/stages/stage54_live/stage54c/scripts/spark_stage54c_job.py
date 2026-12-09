"""Stage 5.4.C Spark job: validation, Iceberg commit and recoverability evidence."""
import json
import os
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

T0 = time.perf_counter_ns()
sys.path.insert(0, "/tmp/s54c_lib")
from contract import C2, Q1, Contract  # noqa: E402

RID = os.environ["S54C_RID"]
NS = os.environ["S54C_NS"]
TOPIC = os.environ["S54C_TOPIC"]
BUCKET = os.environ["S54C_BUCKET"]
GEN = os.environ["S54C_GENERATION"]
CONFIG = os.environ.get("S54C_CONFIG", "C2")
DECLARED = os.environ.get("S54C_DECLARED_TOTAL")

spark = (SparkSession.builder.appName(f"s54c-{RID}-{GEN}")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.lakehouse.type", "rest")
         .config("spark.sql.catalog.lakehouse.uri", "http://iceberg-rest:8181")
         .config("spark.sql.catalog.lakehouse.warehouse", f"s3://{BUCKET}/warehouse/{NS}")
         .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
         .config("spark.sql.catalog.lakehouse.s3.endpoint", "http://ceph-rgw:8080")
         .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
         .config("spark.sql.catalog.lakehouse.s3.access-key-id", os.environ["S54C_KEY"])
         .config("spark.sql.catalog.lakehouse.s3.secret-access-key", os.environ["S54C_SECRET"])
         .config("spark.sql.catalog.lakehouse.client.region", "us-east-1")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
T_STARTUP = time.perf_counter_ns()

contract = Contract()
config = Q1 if CONFIG == "Q1" else C2
schema = {"fields": [{"field": f["name"], "type": f["type"]}
                     for f in contract.spec["structural_schema"]["fields"]]}
manifest = {"declared_total_amount_cents": int(DECLARED)} if DECLARED else None

raw = (spark.read.format("kafka").option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", TOPIC).option("startingOffsets", "earliest")
       .option("endingOffsets", "latest").load())
krows = [(r["partition"], r["offset"], r["value"]) for r in
         raw.select("partition", "offset", "value").collect()]
decoded = []
for part, off, value in krows:
    try:
        payload = json.loads(value.decode("utf-8") if isinstance(value, bytes) else value)
    except ValueError:
        payload = {}
    decoded.append({"case_id": payload.get("case_id"), "event_id": payload.get("event_id"),
                    "payload": payload, "source_partition": part, "source_offset": off,
                    "correction_version": payload.get("correction_version", 0),
                    "decode_error": None if payload.get("event_id") else "DECODE_001"})
for d in decoded:
    v, decision = contract.validate_record(d["payload"], schema, config, d["decode_error"])
    d["violations"], d["record_decision"] = v, decision
T_VALIDATION = time.perf_counter_ns()

# identity: highest correction version wins; identical repeats ignored
by_event = {}
for d in decoded:
    by_event.setdefault(d["event_id"], []).append(d)
roles = {}
winners = []
for eid, items in by_event.items():
    mv = max(x["correction_version"] for x in items)
    top = [x for x in items if x["correction_version"] == mv]
    fps = {json.dumps({k: v for k, v in x["payload"].items() if k != "case_id"}, sort_keys=True) for x in top}
    winner = (min(top, key=lambda x: x["source_offset"]) if len(fps) == 1
              else max(top, key=lambda x: x["source_offset"]))
    winners.append(winner)
    for d in top:
        roles[d["case_id"]] = ("winner" if d is winner else
                               "ignored_idempotent" if len(fps) == 1 else "duplicate_conflict_loser")
    for d in items:
        if d["correction_version"] < mv:
            roles[d["case_id"]] = "superseded_by_correction"

# DSET_001/002 apply to all deliveries; DSET_003 (batch sum) applies to the
# authoritative version of each identity, so a corrected event is not double counted.
ds_all = contract.check_dataset(decoded, config, None)
ds = ds_all
if manifest:
    ds_manifest = contract.check_dataset(
        [{**w, "payload": {k: v for k, v in w["payload"].items() if k != "case_id"}} for w in winners],
        config, manifest)
    ds_rules = [r for r in ds_manifest.get("rules", []) if r["rule_id"] == "DSET_003"]
    ds["rules"] = ds.get("rules", []) + ds_rules
    ds["failed"] = bool(ds["failed"]) or bool(ds_manifest["failed"])
    if ds_manifest["batch_blocked"]:
        ds["batch_blocked"] = True
        ds["scope"] = "batch"

affected = set(ds.get("affected_event_ids", []))
blocked = ds["batch_blocked"]
accepted = []
for d in decoded:
    if blocked or d["record_decision"] == "invalid" or roles.get(d["case_id"]) != "winner":
        continue
    accepted.append({
        "event_id": d["event_id"], "case_id": d["case_id"],
        "customer_id": int(d["payload"].get("customer_id") or 0),
        "amount_cents": int(d["payload"].get("amount_cents") or 0),
        "correction_version": int(d["correction_version"]),
        "contract_version": contract.version, "publication_generation": GEN,
        "source_partition": d["source_partition"], "source_offset": d["source_offset"],
    })

spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{NS}")
ddl = ("event_id STRING, case_id STRING, customer_id BIGINT, amount_cents BIGINT, "
       "correction_version BIGINT, contract_version STRING, publication_generation STRING, "
       "source_partition INT, source_offset BIGINT")
spark.createDataFrame(accepted, schema=ddl).writeTo(f"lakehouse.{NS}.events").using("iceberg").createOrReplace()
T_PERSIST = time.perf_counter_ns()

count = spark.sql(f"SELECT count(*) c FROM lakehouse.{NS}.events").collect()[0]["c"]
snaps = [{"snapshot_id": str(r["snapshot_id"]), "manifest_list": r["manifest_list"]}
         for r in spark.sql(f"SELECT snapshot_id, manifest_list FROM lakehouse.{NS}.events.snapshots").collect()]
manifests = [r["path"] for r in spark.sql(f"SELECT path FROM lakehouse.{NS}.events.manifests").collect()]
data_files = [(r["file_path"], int(r["record_count"])) for r in
              spark.sql(f"SELECT file_path, record_count FROM lakehouse.{NS}.events.files").collect()]
full = [list(r) for r in spark.sql(
    "SELECT event_id, case_id, customer_id, amount_cents, correction_version, contract_version, "
    f"publication_generation, source_partition, source_offset FROM lakehouse.{NS}.events ORDER BY event_id").collect()]
T_VERIFY = time.perf_counter_ns()

print("S54C_RESULT:" + json.dumps({
    "run_id": RID, "namespace": NS, "generation": GEN, "configuration": CONFIG,
    "dataset_result": ds, "batch_blocked": blocked, "accepted_count": count,
    "accepted_rows": accepted,
    "timings_s": {"spark_startup": (T_STARTUP - T0) / 1e9,
                  "kafka_read": (T_VALIDATION - T_STARTUP) / 1e9,
                  "validation": (T_VALIDATION - T_VALIDATION) / 1e9,
                  "persistent_write": (T_PERSIST - T_VALIDATION) / 1e9,
                  "query_verification": (T_VERIFY - T_PERSIST) / 1e9},
    "snapshots": snaps, "manifests": manifests, "data_files": data_files,
    "current_snapshot_id": snaps[-1]["snapshot_id"] if snaps else None,
    "full_iceberg_output": full,
}))
spark.stop()
