"""Stage 5.4.B real Spark contract-validation job.

Reads all events from an isolated Kafka topic, applies the reused Stage 5.3.B
contract engine, computes per-case dispositions, and commits four Iceberg tables:
events (validated), quarantine, replay_ledger and case_dispositions.
Timing markers are emitted for startup, validation, persistence and verification.
"""
import json
import os
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

T_SCRIPT = time.perf_counter_ns()
sys.path.insert(0, "/tmp/stage54a_lib")
from contract import C0, C1, C2, Q0, Q1, Contract  # noqa: E402

RID = os.environ["S54B_RID"]
NS = os.environ["S54B_NS"]
TOPIC = os.environ["S54B_TOPIC"]
BUCKET = os.environ["S54B_BUCKET"]
CONFIG_NAME = os.environ["S54B_CONFIG"]
GROUP = os.environ["S54B_GROUP"]
PHASE = os.environ["S54B_PHASE"]

spark = (
    SparkSession.builder.appName(f"s54b-{RID}-{CONFIG_NAME}-{PHASE}")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lakehouse.type", "rest")
    .config("spark.sql.catalog.lakehouse.uri", "http://iceberg-rest:8181")
    .config("spark.sql.catalog.lakehouse.warehouse", f"s3://{BUCKET}/warehouse/{NS}")
    .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.sql.catalog.lakehouse.s3.endpoint", "http://ceph-rgw:8080")
    .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
    .config("spark.sql.catalog.lakehouse.s3.access-key-id", os.environ["S54B_CEPH_KEY"])
    .config("spark.sql.catalog.lakehouse.s3.secret-access-key", os.environ["S54B_CEPH_SECRET"])
    .config("spark.sql.catalog.lakehouse.client.region", "us-east-1")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
T_STARTUP = time.perf_counter_ns()

CONFIGS = {"C0": C0, "C1": C1, "C2": C2, "Q0": Q0, "Q1": Q1}
config = CONFIGS[CONFIG_NAME]
contract = Contract()
schema = {"fields": [{"field": f["name"], "type": f["type"]}
                     for f in contract.spec["structural_schema"]["fields"]]}

raw = (spark.read.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .option("endingOffsets", "latest")
       .load())
kafka_records = [(r["partition"], r["offset"], r["value"], r["timestamp"])
                 for r in raw.select("partition", "offset", "value", "timestamp").collect()]
T_READ = time.perf_counter_ns()

decoded = []
for part, off, value, ts in kafka_records:
    text = value.decode("utf-8") if isinstance(value, bytes) else value
    try:
        payload = json.loads(text)
    except ValueError:
        payload = {}
    eid = payload.get("event_id")
    decoded.append({
        "case_id": payload.get("case_id", f"unknown-{part}-{off}"),
        "event_id": eid,
        "payload": payload,
        "partition": part, "offset": off, "source_offset": off,
        "kafka_timestamp": str(ts),
        "correction_version": payload.get("correction_version", 0),
        "decode_error": None if isinstance(payload, dict) and eid else "DECODE_001",
    })

for d in decoded:
    violations, decision = contract.validate_record(d["payload"], schema, config, d["decode_error"])
    d["violations"] = violations
    d["record_decision"] = decision

# Identity comparisons must ignore the case tag, which is provenance metadata,
# not part of the validated business payload.
ds_items = [{**d, "payload": {k: v for k, v in d["payload"].items() if k != "case_id"}} for d in decoded]
ds = contract.check_dataset(ds_items, config, None)
T_VALIDATION = time.perf_counter_ns()

# ---- identity resolution ---------------------------------------------------
by_event = {}
for d in decoded:
    by_event.setdefault(d["event_id"], []).append(d)
winner_by_case = {}
identity_role = {}
if CONFIG_NAME == "C0":
    identity_role = {d["case_id"]: "winner" for d in decoded}  # decoding only: no dedup
else:
    for eid, items in by_event.items():
        max_ver = max(x["correction_version"] for x in items)
        top = [x for x in items if x["correction_version"] == max_ver]
        fps = {json.dumps({k: v for k, v in x["payload"].items() if k != "case_id"}, sort_keys=True) for x in top}
        if len(top) == 1:
            winner = top[0]
        elif len(fps) == 1:
            winner = min(top, key=lambda x: x["offset"])  # first identical correction wins
        else:
            winner = max(top, key=lambda x: x["offset"])  # conflicting duplicate: latest offset wins
        for d in top:
            if d is winner:
                identity_role[d["case_id"]] = "winner"
            elif len(fps) == 1:
                identity_role[d["case_id"]] = "ignored_idempotent"
            else:
                identity_role[d["case_id"]] = "duplicate_conflict_loser"
        for d in items:
            if d["correction_version"] < max_ver:
                if d["offset"] > winner["offset"]:
                    identity_role[d["case_id"]] = "ignored_out_of_order"
                else:
                    identity_role[d["case_id"]] = "superseded_by_correction"

affected = set(ds.get("affected_event_ids", []))
affected_groups = set(ds.get("affected_groups", []))
ds_rule_ids = sorted({r["rule_id"] for r in ds.get("rules", [])})
batch_blocked = bool(ds["batch_blocked"]) or (
    config.quarantine_policy == "whole_batch" and
    (ds["failed"] or any(d["record_decision"] == "invalid" for d in decoded)))


def dataset_affected(d):
    if batch_blocked:
        return True
    if f"{d['event_id']}#{d['case_id']}" in affected or d["event_id"] in affected:
        return True
    g = d["payload"].get("transaction_group")
    return g is not None and g in affected_groups


def safe_int(v):
    if isinstance(v, bool):
        return 0
    try:
        return int(v)
    except (TypeError, ValueError):
        return 0  # permissive C0 parse sentinel for missing/wrong-typed fields


accepted_rows = []
quarantine_rows = []
ledger_rows = []
dispositions = {}
for d in decoded:
    rules = [v["rule_id"] for v in d["violations"]]
    role = identity_role.get(d["case_id"], "winner")
    if batch_blocked:
        state, category, ledger = "rejected", "dataset_level_batch", "rejected_batch"
        rules = sorted(set(rules + ds_rule_ids))
    elif d["record_decision"] == "invalid":
        state, category, ledger = "quarantined", "record_level", "rejected_invalid"
    elif dataset_affected(d):
        state, category, ledger = "quarantined", "dataset_level", "rejected_dataset"
        rules = sorted(set(rules + ds_rule_ids))
    elif role == "duplicate_conflict_loser":
        if config.dataset:
            state, category, ledger = "quarantined", "dataset_level", "rejected_dataset"
            rules = sorted(set(rules + ["DSET_001"]))
        else:
            state, category, ledger = "superseded", None, "duplicate_conflict_loser"
    elif role in ("ignored_idempotent", "ignored_out_of_order"):
        state, category, ledger = "superseded", None, role
    elif role == "superseded_by_correction":
        state, category, ledger = "superseded", None, role
    else:
        state, category = "accepted", None
        ledger = "accepted_correction" if d["correction_version"] > 0 else "accepted"
    dispositions[d["case_id"]] = state

    if state == "accepted":
        accepted_rows.append({
            "event_id": d["event_id"], "case_id": d["case_id"],
            "customer_id": safe_int(d["payload"].get("customer_id")),
            "amount_cents": safe_int(d["payload"].get("amount_cents")),
            "parse_degraded": not isinstance(d["payload"].get("amount_cents"), int),
            "correction_version": d["correction_version"],
            "source_partition": d["partition"], "source_offset": d["offset"],
            "contract_version": contract.version,
        })
    if state == "quarantined" or state == "rejected":
        quarantine_rows.append({
            "case_id": d["case_id"], "event_id": d["event_id"],
            "original_payload": d["payload"], "violation_category": category,
            "rule_ids": rules, "contract_version": contract.version,
            "source_partition": d["partition"], "source_offset": d["offset"],
            "correction_version": d["correction_version"],
            "experiment": "stage54b", "run_id": RID, "phase": PHASE,
        })
    ledger_rows.append({
        "case_id": d["case_id"], "event_id": d["event_id"],
        "correction_version": d["correction_version"], "decision": ledger,
        "source_partition": d["partition"], "source_offset": d["offset"],
        "contract_version": contract.version, "experiment": "stage54b",
        "run_id": RID, "phase": PHASE,
    })

spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{NS}")
schemas = {
    "events": "event_id STRING, case_id STRING, customer_id BIGINT, amount_cents BIGINT, correction_version BIGINT, source_partition INT, source_offset BIGINT, contract_version STRING, parse_degraded BOOLEAN",
    "quarantine": "case_id STRING, event_id STRING, original_payload STRING, violation_category STRING, rule_ids STRING, contract_version STRING, source_partition INT, source_offset BIGINT, correction_version BIGINT, experiment STRING, run_id STRING, phase STRING",
    "replay_ledger": "case_id STRING, event_id STRING, correction_version BIGINT, decision STRING, source_partition INT, source_offset BIGINT, contract_version STRING, experiment STRING, run_id STRING, phase STRING",
    "case_dispositions": "case_id STRING, event_id STRING, disposition STRING, source_partition INT, source_offset BIGINT, correction_version BIGINT",
}
data = {
    "events": accepted_rows,
    "quarantine": [{**r, "original_payload": json.dumps(r["original_payload"], sort_keys=True),
                    "rule_ids": json.dumps(r["rule_ids"])} for r in quarantine_rows],
    "replay_ledger": ledger_rows,
    "case_dispositions": [{
        "case_id": d["case_id"], "event_id": d["event_id"],
        "disposition": dispositions[d["case_id"]], "source_partition": d["partition"],
        "source_offset": d["offset"], "correction_version": d["correction_version"],
    } for d in decoded],
}
for name, ddl in schemas.items():
    df = spark.createDataFrame(data[name], schema=ddl)
    df.writeTo(f"lakehouse.{NS}.{name}").using("iceberg").createOrReplace()
T_PERSIST = time.perf_counter_ns()

count = spark.sql(f"SELECT count(*) c FROM lakehouse.{NS}.events").collect()[0]["c"]
snapshots = [{"table": n, "snapshot_id": str(r["snapshot_id"]),
              "committed_at": str(r["committed_at"])}
             for n in ("events", "quarantine", "replay_ledger", "case_dispositions")
             for r in spark.sql(f"SELECT snapshot_id, committed_at FROM lakehouse.{NS}.{n}.snapshots").collect()]
full = [list(r) for r in spark.sql(
    f"SELECT event_id, case_id, customer_id, amount_cents, correction_version, source_partition, source_offset FROM lakehouse.{NS}.events ORDER BY event_id").collect()]
T_VERIFY = time.perf_counter_ns()

marker = {
    "run_id": RID, "group": GROUP, "configuration": CONFIG_NAME, "phase": PHASE,
    "namespace": NS, "topic": TOPIC, "case_count": len(decoded),
    "dataset_result": ds,
    "batch_blocked": batch_blocked,
    "timings_s": {
        "spark_startup": (T_STARTUP - T_SCRIPT) / 1e9,
        "kafka_read": (T_READ - T_STARTUP) / 1e9,
        "validation": (T_VALIDATION - T_READ) / 1e9,
        "persistent_write": (T_PERSIST - T_VALIDATION) / 1e9,
        "query_verification": (T_VERIFY - T_PERSIST) / 1e9,
    },
    "dispositions": dispositions,
    "accepted_rows": accepted_rows,
    "quarantine_rows": quarantine_rows,
    "replay_ledger": ledger_rows,
    "iceberg_count": count,
    "iceberg_snapshots": snapshots,
    "full_normalized_iceberg_output": full,
}
print("S54B_RESULT:" + json.dumps(marker))
spark.stop()
