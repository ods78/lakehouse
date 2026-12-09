"""Stage 5.5 Part 0: mandatory correctness corrections.

0a  RET-06 reconstruction with proven deletion and synchronous mutation polling.
0b  Additive in-place Iceberg schema evolution using ALTER TABLE, not replace.
"""
import hashlib
import json
import subprocess
import time
from collections import Counter

import clickhouse_connect
import requests
import s3fs

from config import (BASE, BUCKET, ENV, REPO, REST, RGW, STAGE53B, STAGE54C,
                    docker_exec, ident, run_id, utc_now)
from engines import ch_client, ceph_storage, run_spark, trino_conn

KAFKA = "lakehouse-kafka"
BOOTSTRAP = "localhost:9092"


def _digest(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _rows_digest(rows):
    return _digest(sorted(tuple(r) for r in rows))


# ---------------------------------------------------------------------------
# Kafka + Spark commit (same real operations as Stage 5.4.C/D)
# ---------------------------------------------------------------------------
def _end_offsets(topic):
    out = docker_exec(KAFKA, "/opt/kafka/bin/kafka-get-offsets.sh", "--bootstrap-server", BOOTSTRAP,
                      "--topic", topic, "--time", "-1", timeout=60)
    res = {}
    for line in out["stdout"].splitlines():
        p = line.strip().split(":")
        if len(p) == 3 and p[0] == topic:
            try:
                res[int(p[1])] = int(p[2])
            except ValueError:
                pass
    return res


def kafka_publish(topic, cases, partitions=2):
    t0 = time.perf_counter_ns()
    docker_exec(KAFKA, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", BOOTSTRAP,
                "--create", "--topic", topic, "--partitions", str(partitions),
                "--replication-factor", "1", timeout=60)
    initial = _end_offsets(topic)
    payloads = "\n".join(f"{i % partitions}:{json.dumps(c, sort_keys=True)}"
                         for i, c in enumerate(cases)) + "\n"
    prod = docker_exec(KAFKA, "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server", BOOTSTRAP,
                       "--topic", topic, "--property", "parse.key=true", "--property", "key.separator=:",
                       input_text=payloads, timeout=120)
    final = _end_offsets(topic)
    out = []
    for line in docker_exec(KAFKA, "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", BOOTSTRAP,
                            "--topic", topic, "--from-beginning", "--property", "print.offset=true",
                            "--property", "print.partition=true",
                            "--max-messages", str(sum(final.values()) or len(cases)),
                            "--timeout-ms", "30000", timeout=90)["stdout"].splitlines():
        p = line.split("\t")
        if len(p) >= 3 and p[0].lower().startswith("partition:") and p[1].lower().startswith("offset:"):
            part, off = int(p[0].split(":")[1]), int(p[1].split(":")[1])
            payload = json.loads("\t".join(p[2:]))
            if off >= initial.get(part, 0):
                out.append({"partition": part, "offset": off, "event_id": payload.get("event_id"),
                            "case_id": payload.get("case_id"), "payload": payload,
                            "event_fingerprint": _digest(payload)})
    return {"topic": topic, "initial_end_offsets": initial, "final_end_offsets": final,
            "new_records": out, "verified": prod["returncode"] == 0 and len(out) == len(cases),
            "duration_s": round((time.perf_counter_ns() - t0) / 1e9, 3)}


def spark_commit(rid, ns, topic, generation):
    subprocess.run(["docker", "exec", "lakehouse-spark-master", "sh", "-c", "mkdir -p /tmp/s54c_lib"],
                   capture_output=True, timeout=30)
    for src, dst in [(STAGE53B / "contract.py", "/tmp/s54c_lib/contract.py"),
                     (STAGE53B / "common.py", "/tmp/s54c_lib/common.py"),
                     (STAGE53B / "contract_specification.json", "/tmp/s54c_lib/contract_specification.json"),
                     (STAGE54C / "scripts" / "spark_stage54c_job.py", "/tmp/s54c_job.py")]:
        cp = subprocess.run(["docker", "cp", str(src), f"lakehouse-spark-master:{dst}"],
                            capture_output=True, text=True, timeout=60)
        if cp.returncode != 0:
            raise RuntimeError(f"copy failed: {src}")
    env = {"S54C_RID": rid, "S54C_NS": ns, "S54C_TOPIC": topic, "S54C_BUCKET": BUCKET,
           "S54C_GENERATION": generation, "S54C_CONFIG": "C2",
           "S54C_KEY": ENV["CEPH_ACCESS_KEY_ID"], "S54C_SECRET": ENV["CEPH_SECRET_ACCESS_KEY"],
           "PYTHONPATH": "/tmp/s54c_lib"}
    cmd = ["docker", "exec"] + sum([["-e", f"{k}={v}"] for k, v in env.items()], []) + [
        "lakehouse-spark-master", "/opt/spark/bin/spark-submit", "--master", "local[2]", "/tmp/s54c_job.py"]
    t0 = time.perf_counter()
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=900)
    for line in out.stdout.splitlines():
        if line.startswith("S54C_RESULT:"):
            marker = json.loads(line.split(":", 1)[1])
            marker["wall_s"] = round(time.perf_counter() - t0, 3)
            return marker
    raise RuntimeError(f"no Spark marker rc={out.returncode}: {out.stdout[-800:]}")


def trino_read(ns, table="events"):
    cur = trino_conn().cursor()
    cur.execute("SELECT event_id, case_id, customer_id, amount_cents, correction_version, "
                f"contract_version, publication_generation, source_partition, source_offset "
                f"FROM lakehouse.{ns}.{table} ORDER BY event_id, case_id")
    return [list(r) for r in cur.fetchall()]


def retention_cases():
    return [{"case_id": f"ret{i}", "event_id": f"e{920000 + i:06d}", "customer_id": i + 1,
             "amount_cents": 200 + i, "correction_version": 0} for i in range(5)]


# ---------------------------------------------------------------------------
# 0a RET-06
# ---------------------------------------------------------------------------
def _mutation_state(db, table="serving_published"):
    c = ch_client()
    rows = c.query(
        "SELECT mutation_id, create_time, is_done, latest_fail_reason, parts_to_do "
        f"FROM system.mutations WHERE database = %(db)s AND table = %(t)s ORDER BY create_time",
        parameters={"db": db, "t": table}).result_rows
    return [{"mutation_id": str(r[0]), "create_time": str(r[1]), "is_done": int(r[2]),
             "latest_fail_reason": r[3], "parts_to_do": int(r[4])} for r in rows]


def ret06(rid):
    ns = ident(f"s55_{rid}_ret06")
    topic = ident(f"s55.{rid}.ret06")
    db = ident(f"s55_{rid}_ret06")
    out = {"scenario": "RET-06 reconstruction with verified deletion",
           "namespace": ns, "topic": topic, "database": db, "generated_at": utc_now(),
           "stages": [], "status": "BLOCKED"}
    t_total = time.perf_counter()
    c = ch_client()
    c.command(f"CREATE DATABASE IF NOT EXISTS {db}")
    ddl = ("event_id String, case_id String, customer_id Int64, amount_cents Int64, "
           "correction_version Int64, contract_version String, publication_generation String, "
           "source_partition Int32, source_offset Int64")
    for t in ("serving_published", "rebuilt"):
        c.command(f"DROP TABLE IF EXISTS {db}.{t}")
        c.command(f"CREATE TABLE {db}.{t} ({ddl}) ENGINE = MergeTree ORDER BY (event_id, case_id)")

    cases = retention_cases()
    k = kafka_publish(topic, cases)
    out["stages"].append({"stage": "kafka_publish", "verified": k["verified"],
                          "records": len(k["new_records"]), "duration_s": k["duration_s"]})
    marker = spark_commit(rid, ns, topic, "g1")
    out["stages"].append({"stage": "iceberg_commit", "accepted_count": marker["accepted_count"],
                          "snapshot": marker.get("snapshots", [{}])[-1].get("snapshot_id"),
                          "wall_s": marker["wall_s"]})
    persistent_initial = marker["full_iceberg_output"]
    out["persistent_committed"] = len(persistent_initial)
    out["persistent_rows"] = persistent_initial

    # publication: stage, reconcile, exchange (same operations, isolated DB)
    c.insert(f"{db}.serving_published",
             [(r["event_id"], r["case_id"], int(r["customer_id"]), int(r["amount_cents"]),
               int(r["correction_version"]), r["contract_version"], r["publication_generation"],
               int(r["source_partition"]), int(r["source_offset"]))
              for r in marker["accepted_rows"]],
             column_names=["event_id", "case_id", "customer_id", "amount_cents", "correction_version",
                           "contract_version", "publication_generation", "source_partition", "source_offset"])
    served_before_rows = [list(r) for r in ch_client().query(
        f"SELECT event_id, case_id, customer_id, amount_cents, correction_version, contract_version, "
        f"publication_generation, source_partition, source_offset FROM {db}.serving_published "
        "ORDER BY event_id, case_id").result_rows]
    out["serving_before"] = len(served_before_rows)
    out["serving_before_rows"] = served_before_rows
    out["publication_reconciled"] = _rows_digest(served_before_rows) == _rows_digest(persistent_initial)

    ids = [r[0] for r in served_before_rows]
    vals = ",".join("('" + str(i).replace("'", "''") + "')" for i in sorted(set(ids)))
    t_mut = time.perf_counter()
    ch_client().command(
        f"ALTER TABLE {db}.serving_published DELETE WHERE event_id IN ({vals}) SETTINGS mutations_sync = 2")
    mutation_request_s = time.perf_counter() - t_mut
    t_complete = time.perf_counter()
    states = []
    deadline = time.time() + 120
    while time.time() < deadline:
        states = _mutation_state(db)
        if states and all(s["is_done"] for s in states):
            break
        time.sleep(0.2)
    mutation_completion_s = time.perf_counter() - t_complete
    out["mutation_request_s"] = round(mutation_request_s, 4)
    out["mutation_completion_s"] = round(mutation_completion_s, 4)
    out["mutations"] = states
    out["mutation_completed"] = bool(states) and all(s["is_done"] for s in states)

    # independent client, fresh connection
    served_after_rows = [list(r) for r in ch_client().query(
        f"SELECT event_id, case_id, customer_id, amount_cents, correction_version, contract_version, "
        f"publication_generation, source_partition, source_offset FROM {db}.serving_published "
        "ORDER BY event_id, case_id").result_rows]
    out["serving_after"] = len(served_after_rows)
    out["serving_after_rows"] = served_after_rows

    t_persist = time.perf_counter()
    persistent = trino_read(ns)
    out["persistent_retrieval_s"] = round(time.perf_counter() - t_persist, 4)
    out["persistent_retrieved"] = len(persistent)
    out["persistent_rows_after"] = persistent

    t_rebuild = time.perf_counter()
    if persistent:
        ch_client().insert(f"{db}.rebuilt", [tuple(r) for r in persistent],
                           column_names=["event_id", "case_id", "customer_id", "amount_cents",
                                         "correction_version", "contract_version",
                                         "publication_generation", "source_partition", "source_offset"])
    rebuilt = [list(r) for r in ch_client().query(
        f"SELECT event_id, case_id, customer_id, amount_cents, correction_version, contract_version, "
        f"publication_generation, source_partition, source_offset FROM {db}.rebuilt "
        "ORDER BY event_id, case_id").result_rows]
    out["reconstruction_s"] = round(time.perf_counter() - t_rebuild, 4)
    out["rebuilt_rows"] = rebuilt

    oracle = sorted([list(r) for r in persistent_initial])
    out["expected_rows"] = oracle
    out["identity_match"] = Counter(r[0] for r in rebuilt) == Counter(r["event_id"] for r in cases)
    out["value_match_persistent"] = sorted(persistent) == oracle
    out["value_match_rebuilt"] = sorted(rebuilt) == sorted(persistent)
    out["provenance_match"] = all(
        [r[6], int(r[7]), int(r[8])] == [p[6], int(p[7]), int(p[8])]
        for r, p in zip(sorted(rebuilt), sorted(persistent)))
    out["multiplicity_match"] = Counter(r[0] for r in rebuilt) == Counter(r[0] for r in persistent)
    out["object_verification"] = ceph_storage(ns)
    out["total_scenario_s"] = round(time.perf_counter() - t_total, 3)

    gates = {
        "five_published": out["persistent_committed"] == 5,
        "serving_before_five": out["serving_before"] == 5,
        "publication_reconciled": out["publication_reconciled"],
        "mutation_completed": out["mutation_completed"],
        "zero_serving_objects_independently_observed": out["serving_after"] == 0,
        "persistent_five_via_trino": out["persistent_retrieved"] == 5,
        "rebuilt_five": len(rebuilt) == 5,
        "identity_match": out["identity_match"],
        "value_match_persistent": out["value_match_persistent"],
        "value_match_rebuilt": out["value_match_rebuilt"],
        "provenance_match": out["provenance_match"],
        "multiplicity_match": out["multiplicity_match"],
    }
    out["gates"] = gates
    out["status"] = "PASS" if all(gates.values()) else "FAILED"
    return out


# ---------------------------------------------------------------------------
# 0b additive schema evolution
# ---------------------------------------------------------------------------
def _spark_p0(mode, ns):
    env = {"S55_MODE": mode, "S55_NS": ns, "S55_BUCKET": BUCKET,
           "S55_KEY": ENV["CEPH_ACCESS_KEY_ID"], "S55_SECRET": ENV["CEPH_SECRET_ACCESS_KEY"],
           "PYTHONPATH": "/tmp/s55"}
    return run_spark("spark_part0.py", env, timeout=900)


def _metadata_doc(ns):
    r = requests.get(f"{REST}/namespaces/{ns}/tables/additive", timeout=20)
    d = r.json()
    loc = d.get("metadata-location")
    if not loc:
        return {"rest": d, "metadata": {}}
    fs = s3fs.S3FileSystem(key=ENV["CEPH_ACCESS_KEY_ID"], secret=ENV["CEPH_SECRET_ACCESS_KEY"],
                           client_kwargs={"endpoint_url": RGW}, anon=False)
    key = loc.replace("s3://", "")
    with fs.open(key, "rb") as f:
        doc = json.loads(f.read())
    return {"rest": d, "metadata_location": loc, "metadata": doc,
            "metadata_version": doc.get("metadata-version") or (len(doc.get("metadata-log", [])) + 1),
            "current_schema_id": doc.get("current-schema-id"),
            "schemas": doc.get("schemas", []),
            "snapshots": doc.get("snapshots", [])}


def additive_schema(rid):
    ns = ident(f"s55_{rid}_p0")
    out = {"scenario": "in-place additive Iceberg schema evolution (ALTER TABLE ADD COLUMN)",
           "namespace": ns, "table": f"lakehouse.{ns}.additive", "generated_at": utc_now(),
           "status": "BLOCKED", "steps": {}}
    t0 = time.perf_counter()
    create = _spark_p0("create", ns)
    meta1 = _metadata_doc(ns)
    out["steps"]["create"] = {"rows_before": create.get("rows_before"),
                              "schema_before": create.get("schema_before"),
                              "snapshot_id": meta1["metadata"].get("snapshots", [{}])[-1].get("snapshot-id") if meta1["metadata"].get("snapshots") else None,
                              "metadata_version": meta1.get("metadata_version"),
                              "schema_id": meta1.get("current_schema_id")}
    alter = _spark_p0("alter", ns)
    meta2 = _metadata_doc(ns)
    out["steps"]["alter"] = {"schema_after_alter": alter.get("schema_after"),
                             "rows_after_alter": alter.get("rows_after_alter"),
                             "old_rows_after_alter": alter.get("old_rows_after_alter"),
                             "metadata_version": meta2.get("metadata_version"),
                             "schema_id": meta2.get("current_schema_id"),
                             "schema_fields": [f.get("name") for f in
                                               (meta2["metadata"].get("schemas") or [{}])[-1].get("fields", [])]}
    append = _spark_p0("append", ns)
    meta3 = _metadata_doc(ns)
    out["steps"]["append"] = {"rows_after_append": append.get("rows_after_append"),
                              "metadata_version": meta3.get("metadata_version"),
                              "snapshot_count": len(meta3["metadata"].get("snapshots", []))}
    read = _spark_p0("read", ns)
    out["steps"]["read"] = read
    out["spark_all_rows"] = read.get("all_rows")
    out["spark_snapshots"] = read.get("snapshots")
    out["metadata"] = {"metadata_versions": [meta1.get("metadata_version"), meta2.get("metadata_version"),
                                             meta3.get("metadata_version")],
                       "schema_ids": [meta1.get("current_schema_id"), meta2.get("current_schema_id"),
                                      meta3.get("current_schema_id")],
                       "snapshot_ids": [s.get("snapshot-id") for s in meta3["metadata"].get("snapshots", [])],
                       "current_snapshot_id": meta3["metadata"].get("current-snapshot-id"),
                       "schemas": meta3["metadata"].get("schemas", [])}

    cur = trino_conn().cursor()
    cur.execute(f"SELECT id, grp, CAST(amount AS VARCHAR), qty, note, extra_note "
                f"FROM lakehouse.{ns}.additive ORDER BY id")
    trino_rows = [list(r) for r in cur.fetchall()]
    out["trino_all_rows"] = trino_rows
    out["trino_schema"] = [list(r) for r in cur.execute(f"DESCRIBE lakehouse.{ns}.additive").fetchall()]

    old_rows = [r for r in read["all_rows"] if int(r[0]) <= 5]
    new_rows = [r for r in read["all_rows"] if int(r[0]) > 5]
    gates = {
        "initial_five_rows": create.get("rows_before") == 5,
        "alter_preserved_rows": alter.get("rows_after_alter") == 5,
        "alter_added_attribute": "extra_note" in (alter.get("schema_after") or ""),
        "old_rows_have_null_extra": all(r[5] is None for r in old_rows),
        "new_rows_have_extra_values": all(r[5] is not None for r in new_rows),
        "appended_three_rows": append.get("rows_after_append") == 8,
        "spark_has_all_eight": len(read["all_rows"]) == 8,
        "trino_matches_spark": sorted(trino_rows) == sorted(read["all_rows"]),
        "at_least_two_snapshots": len(meta3["metadata"].get("snapshots", [])) >= 2,
        "schema_id_advanced": len(meta3["metadata"].get("schemas", [])) >= 2,
    }
    out["gates"] = gates
    out["status"] = "PASS" if all(gates.values()) else "FAILED"
    out["duration_s"] = round(time.perf_counter() - t0, 3)
    return out


def run(rid=None):
    rid = rid or run_id()
    BASE_RESULTS = BASE / "results"
    BASE_RESULTS.mkdir(parents=True, exist_ok=True)
    results = {}
    for name, fn in (("ret06", ret06), ("additive_schema", additive_schema)):
        t0 = time.perf_counter()
        try:
            results[name] = fn(rid)
        except Exception as exc:  # noqa: BLE001
            results[name] = {"status": "BLOCKED", "error": f"{type(exc).__name__}: {exc}",
                             "generated_at": utc_now()}
        results[name]["run_id"] = rid
        results[name]["stage_wall_s"] = round(time.perf_counter() - t0, 3)
    (BASE_RESULTS / "part0_results.json").write_text(json.dumps(results, indent=2) + "\n")
    return results


if __name__ == "__main__":
    r = run()
    print(json.dumps({k: v.get("status") for k, v in r.items()}, indent=2))
