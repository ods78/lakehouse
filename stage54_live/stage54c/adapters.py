"""Real service adapters for Stage 5.4.C with corrected offset, cleanup and Ceph checks."""
import hashlib
import json
import subprocess
import time

import clickhouse_connect
import requests
import s3fs
from trino.dbapi import connect

from config import ENV, STAGE53B, BASE, docker_exec, ident

KAFKA = "lakehouse-kafka"
BOOTSTRAP = "localhost:9092"
CH_PORT = int(ENV["CLICKHOUSE_HTTP_HOST_PORT"])
TRINO_PORT = int(ENV["TRINO_HOST_PORT"])
RGW = f"http://127.0.0.1:{int(ENV['CEPH_RGW_HOST_PORT'])}"
REST = "http://127.0.0.1:18181/v1"


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def digest(obj):
    return hashlib.sha256(canonical(obj).encode("utf-8")).hexdigest()


# ---- Kafka with initial end-offset verification ----------------------------
def _end_offsets(topic):
    out = docker_exec(KAFKA, "/opt/kafka/bin/kafka-get-offsets.sh",
                      "--bootstrap-server", BOOTSTRAP, "--topic", topic, "--time", "-1", timeout=60)
    res = {}
    for line in out["stdout"].splitlines():
        parts = line.strip().split(":")
        if len(parts) == 3 and parts[0] == topic:
            try:
                res[int(parts[1])] = int(parts[2])
            except ValueError:
                pass
    return res


def kafka_publish(topic, cases):
    t0 = time.perf_counter_ns()
    created = docker_exec(KAFKA, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", BOOTSTRAP,
                          "--create", "--topic", topic, "--partitions", "1", "--replication-factor", "1", timeout=60)
    describe = docker_exec(KAFKA, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", BOOTSTRAP,
                           "--describe", "--topic", topic, timeout=60)
    topic_id = None
    for tok in describe["stdout"].replace(":", " ").split():
        pass
    for line in describe["stdout"].splitlines():
        if "TopicId:" in line:
            topic_id = line.split("TopicId:")[1].split()[0]
    initial = _end_offsets(topic)
    lines = "\n".join(canonical(c) for c in cases) + "\n"
    prod = docker_exec(KAFKA, "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server",
                       BOOTSTRAP, "--topic", topic, input_text=lines, timeout=120)
    final = _end_offsets(topic)
    cons = docker_exec(KAFKA, "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server", BOOTSTRAP,
                       "--topic", topic, "--from-beginning", "--property", "print.offset=true",
                       "--property", "print.partition=true", "--max-messages", str(sum(final.values()) or len(cases)),
                       "--timeout-ms", "30000", timeout=90)
    appended = []
    for line in cons["stdout"].splitlines():
        p = line.split("\t")
        if len(p) >= 3 and p[0].lower().startswith("partition:") and p[1].lower().startswith("offset:"):
            part, off = int(p[0].split(":")[1]), int(p[1].split(":")[1])
            payload = json.loads("\t".join(p[2:]))
            if off >= initial.get(part, 0):
                appended.append({"partition": part, "offset": off,
                                 "event_id": payload.get("event_id"),
                                 "case_id": payload.get("case_id"),
                                 "event_fingerprint": digest(payload), "payload": payload})
    expected_ids = [c["event_id"] for c in cases]
    observed_ids = [r["event_id"] for r in appended]
    ok = (prod["returncode"] == 0 and observed_ids == expected_ids and
          all(final.get(p, 0) >= initial.get(p, 0) for p in initial))
    return {"topic": topic, "topic_id": topic_id, "initial_end_offsets": initial,
            "final_end_offsets": final, "topic_create_rc": created["returncode"],
            "producer_rc": prod["returncode"], "new_records": appended,
            "new_record_count": len(appended), "expected_event_ids": expected_ids,
            "observed_event_ids": observed_ids, "verified": ok,
            "duration_s": (time.perf_counter_ns() - t0) / 1e9}


# ---- Spark commit ---------------------------------------------------------
def spark_commit(rid, ns, topic, bucket, generation, config="C2", declared=None, inject_before=False):
    if inject_before:
        return {"injected_failure": "before_iceberg_commit", "generation": generation,
                "spark_returncode": None, "accepted_count": None}
    subprocess.run(["docker", "exec", "lakehouse-spark-master", "sh", "-c", "mkdir -p /tmp/s54c_lib"],
                   capture_output=True, timeout=30)
    for src, dst in [(STAGE53B / "contract.py", "/tmp/s54c_lib/contract.py"),
                     (STAGE53B / "common.py", "/tmp/s54c_lib/common.py"),
                     (STAGE53B / "contract_specification.json", "/tmp/s54c_lib/contract_specification.json"),
                     (BASE / "scripts" / "spark_stage54c_job.py", "/tmp/s54c_job.py")]:
        cp = subprocess.run(["docker", "cp", str(src), f"lakehouse-spark-master:{dst}"],
                            capture_output=True, text=True, timeout=60)
        if cp.returncode != 0:
            raise RuntimeError(f"copy failed: {src}")
    env = {"S54C_RID": rid, "S54C_NS": ns, "S54C_TOPIC": topic, "S54C_BUCKET": bucket,
           "S54C_GENERATION": generation, "S54C_CONFIG": config,
           "S54C_KEY": ENV["CEPH_ACCESS_KEY_ID"], "S54C_SECRET": ENV["CEPH_SECRET_ACCESS_KEY"],
           "PYTHONPATH": "/tmp/s54c_lib"}
    if declared is not None:
        env["S54C_DECLARED_TOTAL"] = str(declared)
    cmd = ["docker", "exec"] + sum([["-e", f"{k}={v}"] for k, v in env.items()], []) + [
        "lakehouse-spark-master", "/opt/spark/bin/spark-submit", "--master", "local[2]", "/tmp/s54c_job.py"]
    t0 = time.perf_counter_ns()
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=900)
    marker = None
    for line in out.stdout.splitlines():
        if line.startswith("S54C_RESULT:"):
            marker = json.loads(line.split(":", 1)[1])
    if marker is None:
        raise RuntimeError(f"no Spark marker rc={out.returncode}: {out.stdout[-600:]}")
    marker["spark_returncode"] = out.returncode
    marker["adapter_wall_s"] = (time.perf_counter_ns() - t0) / 1e9
    return marker


# ---- ClickHouse ledger and generation-specific serving --------------------
def ch_client():
    return clickhouse_connect.get_client(host="127.0.0.1", port=CH_PORT,
                                         username=ENV["CLICKHOUSE_USER"], password=ENV["CLICKHOUSE_PASSWORD"])


class Serving:
    def __init__(self, db):
        self.db = db
        self.ch = ch_client()
        self.ch.command(f"CREATE DATABASE IF NOT EXISTS {db}")
        self.ch.command(f"""CREATE TABLE IF NOT EXISTS {db}.publication_ledger (
            publication_id String, generation String, contract_version String,
            source_offsets String, iceberg_table String, iceberg_snapshot_id String,
            persistent_digest String, serving_digest String, status String,
            reconciliation_status String, visibility_status String,
            failure_history String, created_at DateTime
        ) ENGINE = MergeTree ORDER BY (publication_id, generation)""")
        self.ddl = ("event_id String, case_id String, customer_id Int64, amount_cents Int64, "
                    "correction_version Int64, contract_version String, publication_generation String, "
                    "source_partition Int32, source_offset Int64")
        self._ensure_table("serving_published")
        self._ensure_table("serving_initial")

    def _ensure_table(self, name):
        self.ch.command(f"CREATE TABLE IF NOT EXISTS {self.db}.{name} ({self.ddl}) ENGINE = MergeTree "
                        "ORDER BY (event_id, case_id)")

    def ensure_staging(self, gen):
        self._ensure_table(ident("staging_" + gen))

    def write_staging(self, gen, rows, partial=False):
        self.ensure_staging(gen)
        tbl = ident("staging_" + gen)
        self.ch.command(f"TRUNCATE TABLE IF EXISTS {self.db}.{tbl}")
        data = [(r["event_id"], r["case_id"], int(r["customer_id"]), int(r["amount_cents"]),
                 int(r["correction_version"]), r["contract_version"], r["publication_generation"],
                 int(r["source_partition"]), int(r["source_offset"])) for r in rows]
        if partial:
            data = data[:max(1, len(data) // 2)]
        if data:
            self.ch.insert(f"{self.db}.{tbl}", data, column_names=[
                "event_id", "case_id", "customer_id", "amount_cents", "correction_version",
                "contract_version", "publication_generation", "source_partition", "source_offset"])
        return len(data)

    def read(self, table):
        cols = "event_id, case_id, customer_id, amount_cents, correction_version, contract_version, publication_generation, source_partition, source_offset"
        return [list(r) for r in self.ch.query(f"SELECT {cols} FROM {self.db}.{table} ORDER BY event_id, case_id").result_rows]

    def current_generation(self):
        rows = self.ch.query(f"SELECT generation, status, visibility_status FROM {self.db}.publication_ledger "
                             "WHERE status = 'PUBLISHED' ORDER BY created_at DESC, generation DESC LIMIT 1").result_rows
        return rows[0] if rows else (None, None, None)

    def ledger(self, record):
        self.ch.insert(f"{self.db}.publication_ledger", [(
            record["publication_id"], record["generation"], record["contract_version"],
            canonical(record["source_offsets"]), record["iceberg_table"], record["iceberg_snapshot_id"],
            record["persistent_digest"], record["serving_digest"], record["status"],
            record["reconciliation_status"], record["visibility_status"],
            canonical(record["failure_history"]), record["created_at"])], column_names=[
                "publication_id", "generation", "contract_version", "source_offsets", "iceberg_table",
                "iceberg_snapshot_id", "persistent_digest", "serving_digest", "status",
                "reconciliation_status", "visibility_status", "failure_history", "created_at"])

    def ledger_rows(self):
        return [list(r) for r in self.ch.query(f"SELECT publication_id, generation, status, reconciliation_status, "
                f"visibility_status, failure_history FROM {self.db}.publication_ledger ORDER BY created_at, generation").result_rows]

    def exchange(self, gen):
        self.ch.command(f"EXCHANGE TABLES {self.db}.{ident('staging_' + gen)} AND {self.db}.serving_published")
        return True

    def delete_events(self, identities):
        if not identities:
            return 0
        vals = ",".join("('" + e.replace("'", "''") + "')" for e in sorted(set(identities)))
        self.ch.command(f"ALTER TABLE {self.db}.serving_published DELETE WHERE event_id IN ({vals})")
        return len(set(identities))

    def parts(self):
        return [list(r) for r in self.ch.query(
            f"SELECT name, rows, bytes_on_disk FROM system.parts WHERE database='{self.db}' "
            "AND table='serving_published' AND active ORDER BY name").result_rows]


# ---- Trino independent read ----------------------------------------------
def trino_read(ns):
    conn = connect(host="127.0.0.1", port=TRINO_PORT, user="lakehouse-dq", catalog="lakehouse")
    cur = conn.cursor()
    cur.execute("SELECT event_id, case_id, customer_id, amount_cents, correction_version, contract_version, "
                f"publication_generation, source_partition, source_offset FROM lakehouse.{ns}.events ORDER BY event_id, case_id")
    rows = [list(r) for r in cur.fetchall()]
    cur.execute(f'SELECT snapshot_id, manifest_list FROM lakehouse.{ns}."events$snapshots"')
    snaps = [[str(r[0]), r[1]] for r in cur.fetchall()]
    return {"rows": rows, "snapshots": snaps}


# ---- Ceph current-snapshot recoverability --------------------------------
def ceph_recoverable(marker, inject_unavailable=False):
    if inject_unavailable:
        return {"verified": False, "reason": "injected persistent-storage unavailability",
                "objects": [], "current_snapshot_id": marker.get("current_snapshot_id")}
    fs = s3fs.S3FileSystem(key=ENV["CEPH_ACCESS_KEY_ID"], secret=ENV["CEPH_SECRET_ACCESS_KEY"],
                           client_kwargs={"endpoint_url": RGW}, anon=False)
    paths = []
    for s in marker.get("snapshots", []):
        if s.get("manifest_list"):
            paths.append(("manifest_list", s["manifest_list"]))
    for m in marker.get("manifests", []):
        paths.append(("manifest", m))
    for f, _ in marker.get("data_files", []):
        paths.append(("data", f))
    checked = []
    for kind, p in paths:
        key = p.replace("s3://", "")
        try:
            with fs.open(key, "rb") as fh:
                head = fh.read(64)
            checked.append({"kind": kind, "path": key, "readable": True, "head_bytes": len(head)})
        except Exception as exc:
            checked.append({"kind": kind, "path": key, "readable": False,
                            "error": f"{type(exc).__name__}: {exc}"})
    verified = bool(checked) and all(c["readable"] for c in checked)
    return {"verified": verified, "current_snapshot_id": marker.get("current_snapshot_id"),
            "objects": checked, "snapshot_count": len(marker.get("snapshots", [])),
            "manifest_count": len(marker.get("manifests", [])),
            "data_file_count": len(marker.get("data_files", []))}


# ---- strict allowlist cleanup --------------------------------------------
def cleanup(owned):
    """owned = {topic, ns, bucket, db, tables:[...]}. Only exact owned names are removed."""
    results = {"ownership": owned, "actions": []}
    topic = owned["topic"]
    if topic.startswith("stage54c."):
        r = docker_exec(KAFKA, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", BOOTSTRAP,
                        "--delete", "--topic", topic, timeout=60)
        results["actions"].append({"resource": topic, "kind": "kafka_topic", "status": r["returncode"]})
    ns = owned["ns"]
    if ns.startswith("s54c_"):
        for t in owned["tables"]:
            r = requests.delete(f"{REST}/namespaces/{ns}/tables/{t}", timeout=15)
            results["actions"].append({"resource": f"{ns}.{t}", "kind": "iceberg_table", "status": r.status_code,
                                       "response": r.text[:200] if r.status_code >= 400 else None})
        r = requests.delete(f"{REST}/namespaces/{ns}", timeout=15)
        results["actions"].append({"resource": ns, "kind": "iceberg_namespace", "status": r.status_code,
                                   "response": r.text[:200] if r.status_code >= 400 else None})
    bucket = owned["bucket"]
    if bucket.startswith("s54c-"):
        fs = s3fs.S3FileSystem(key=ENV["CEPH_ACCESS_KEY_ID"], secret=ENV["CEPH_SECRET_ACCESS_KEY"],
                               client_kwargs={"endpoint_url": RGW}, anon=False)
        try:
            fs.rm(bucket)
            results["actions"].append({"resource": bucket, "kind": "ceph_bucket", "status": "removed"})
        except Exception as exc:
            results["actions"].append({"resource": bucket, "kind": "ceph_bucket",
                                       "status": f"{type(exc).__name__}: {exc}"})
    db = owned["db"]
    if db.startswith("s54c_"):
        try:
            ch_client().command(f"DROP DATABASE IF EXISTS {db}")
            results["actions"].append({"resource": db, "kind": "clickhouse_db", "status": "dropped"})
        except Exception as exc:
            results["actions"].append({"resource": db, "kind": "clickhouse_db",
                                       "status": f"{type(exc).__name__}: {exc}"})
    results["failed_actions"] = [a for a in results["actions"] if not (
        str(a["status"]) in ("0", "200", "204", "removed", "dropped") or
        (str(a["status"]) == "404" and "does not exist" in str(a.get("response", ""))))]
    results["absent_actions"] = [a for a in results["actions"]
                                 if str(a["status"]) == "404" and "does not exist" in str(a.get("response", ""))]
    return results
