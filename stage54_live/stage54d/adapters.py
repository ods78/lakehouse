"""Real service adapters for Stage 5.4.D."""
import hashlib
import json
import subprocess
import time

import clickhouse_connect
import requests
import s3fs
from trino.dbapi import connect

from config import BASE, ENV, STAGE53B, STAGE54C, docker_exec, ident

REST = "http://127.0.0.1:18181/v1"
RGW = f"http://127.0.0.1:{int(ENV['CEPH_RGW_HOST_PORT'])}"


def spark_job(mode, rid, ns, bucket, extra_env=None):
    subprocess.run(["docker", "exec", "lakehouse-spark-master", "sh", "-c", "mkdir -p /tmp/s54d_lib"],
                   capture_output=True, timeout=30)
    for src, dst in [(STAGE53B / "common.py", "/tmp/s54d_lib/common.py"),
                     (BASE / "workloads.py", "/tmp/s54d_lib/workloads.py"),
                     (BASE / "scripts" / "spark_interop_job.py", "/tmp/s54d_job.py")]:
        cp = subprocess.run(["docker", "cp", str(src), f"lakehouse-spark-master:{dst}"],
                            capture_output=True, text=True, timeout=60)
        if cp.returncode != 0:
            raise RuntimeError(f"copy failed {src}")
    env = {"S54D_MODE": mode, "S54D_NS": ns, "S54D_BUCKET": bucket, "S54D_RID": rid,
           "S54D_KEY": ENV["CEPH_ACCESS_KEY_ID"], "S54D_SECRET": ENV["CEPH_SECRET_ACCESS_KEY"],
           "PYTHONPATH": "/tmp/s54d_lib"}
    env.update(extra_env or {})
    cmd = ["docker", "exec"] + sum([["-e", f"{k}={v}"] for k, v in env.items()], []) + [
        "lakehouse-spark-master", "/opt/spark/bin/spark-submit", "--master", "local[2]", "/tmp/s54d_job.py"]
    t0 = time.perf_counter_ns()
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=900)
    for line in out.stdout.splitlines():
        if line.startswith("S54D_RESULT:"):
            m = json.loads(line.split(":", 1)[1])
            m["adapter_elapsed_s"] = (time.perf_counter_ns() - t0) / 1e9
            m["returncode"] = out.returncode
            return m
    raise RuntimeError(f"no Spark marker rc={out.returncode}: {out.stdout[-600:]}")


def snapshot_rest(ns, table="events"):
    r = requests.get(f"{REST}/namespaces/{ns}/tables/{table}", timeout=15)
    r.raise_for_status()
    d = r.json()
    current = str(d.get("current-snapshot-id", "") or "")
    if not current and d.get("metadata-location"):
        import s3fs as _s3
        key = d["metadata-location"].replace("s3://", "")
        fs = _s3.S3FileSystem(key=ENV["CEPH_ACCESS_KEY_ID"], secret=ENV["CEPH_SECRET_ACCESS_KEY"],
                             client_kwargs={"endpoint_url": RGW}, anon=False)
        with fs.open(key, "rb") as f:
            meta = json.loads(f.read())
        current = str(meta.get("current-snapshot-id", ""))
    return {"metadata_location": d.get("metadata-location"),
            "snapshot_id": current, "current_snapshot_id": current}


def trino_outputs(ns, with_extra):
    conn = connect(host="127.0.0.1", port=int(ENV["TRINO_HOST_PORT"]), user="lakehouse-dq", catalog="lakehouse")
    cur = conn.cursor()
    extra = ", CAST(extra AS VARCHAR) extra" if with_extra else ""
    queries = {
        "IT-01_full": f"SELECT id, grp, CAST(amount AS VARCHAR) amount, qty, note{extra} FROM lakehouse.{ns}.events ORDER BY id",
        "IT-03_grouped": f"SELECT grp, CAST(SUM(amount) AS VARCHAR) total, COUNT(*) n FROM lakehouse.{ns}.events GROUP BY grp ORDER BY grp",
        "IT-04_join": f"SELECT e.id, e.grp, d.label FROM lakehouse.{ns}.events e JOIN lakehouse.{ns}.dims d ON e.grp = d.grp ORDER BY e.id",
        "IT-05_nulls": f"SELECT COUNT(*) FROM lakehouse.{ns}.events WHERE note IS NULL",
        "IT-06_decimal": f"SELECT CAST(SUM(amount * qty) AS VARCHAR) FROM lakehouse.{ns}.events",
        "IT-07_distinct": f"SELECT COUNT(DISTINCT id) FROM lakehouse.{ns}.events",
        "IT-07_multiplicity": f"SELECT id, COUNT(*) n FROM lakehouse.{ns}.events GROUP BY id ORDER BY id",
        "IT-09_update": f"SELECT CAST(amount AS VARCHAR) FROM lakehouse.{ns}.events WHERE id = 1",
        "IT-10_delete": f"SELECT COUNT(*) FROM lakehouse.{ns}.events WHERE id = 11",
    }
    if with_extra:
        queries["IT-08_extra"] = f"SELECT id, CAST(extra AS VARCHAR) extra FROM lakehouse.{ns}.events ORDER BY id"
    out = {}
    for k, q in queries.items():
        cur.execute(q)
        out[k] = [list(norm(r)) for r in cur.fetchall()]
    cur.execute(f'SELECT snapshot_id FROM lakehouse.{ns}."events$snapshots"')
    out["snapshots"] = [[str(r[0])] for r in cur.fetchall()]
    return out


def starrocks_catalog(catalog, create=True):
    """Create or drop a research-only external Iceberg REST catalog. SQL evidence is redacted."""
    if create:
        sql = ("CREATE EXTERNAL CATALOG " + catalog + " PROPERTIES ("
               '"type"="iceberg","iceberg.catalog.type"="rest",'
               '"uri"="http://iceberg-rest:8181","aws.s3.endpoint"="http://ceph-rgw:8080",'
               '"aws.s3.access_key"="<redacted>","aws.s3.secret_key"="<redacted>",'
               '"aws.region"="us-east-1")')
    else:
        sql = "DROP CATALOG " + catalog
    r = docker_exec("lakehouse-starrocks-fe", "mysql", "-h", "127.0.0.1", "-P", "9030", "-uroot", "-e", sql, timeout=120)
    shown = docker_exec("lakehouse-starrocks-fe", "mysql", "-h", "127.0.0.1", "-P", "9030", "-uroot",
                        "-e", "SHOW CATALOGS", timeout=60)
    return {"returncode": r["returncode"], "error": r["stderr"][:500],
            "redacted_sql": sql, "catalogs": shown["stdout"]}


def starrocks_outputs(catalog, ns, with_extra):
    extra = ", extra" if with_extra else ""
    queries = {
        "IT-01_full": f"SELECT id, grp, CAST(amount AS VARCHAR) amount, qty, note{extra} FROM {catalog}.{ns}.events ORDER BY id",
        "IT-03_grouped": f"SELECT grp, CAST(SUM(amount) AS VARCHAR) total, COUNT(*) n FROM {catalog}.{ns}.events GROUP BY grp ORDER BY grp",
        "IT-04_join": f"SELECT e.id, e.grp, d.label FROM {catalog}.{ns}.events e JOIN {catalog}.{ns}.dims d ON e.grp = d.grp ORDER BY e.id",
        "IT-05_nulls": f"SELECT COUNT(*) FROM {catalog}.{ns}.events WHERE note IS NULL",
        "IT-06_decimal": f"SELECT CAST(SUM(amount * qty) AS VARCHAR) FROM {catalog}.{ns}.events",
        "IT-07_distinct": f"SELECT COUNT(DISTINCT id) FROM {catalog}.{ns}.events",
        "IT-07_multiplicity": f"SELECT id, COUNT(*) n FROM {catalog}.{ns}.events GROUP BY id ORDER BY id",
        "IT-09_update": f"SELECT CAST(amount AS VARCHAR) FROM {catalog}.{ns}.events WHERE id = 1",
        "IT-10_delete": f"SELECT COUNT(*) FROM {catalog}.{ns}.events WHERE id = 11",
    }
    if with_extra:
        queries["IT-08_extra"] = f"SELECT id, extra FROM {catalog}.{ns}.events ORDER BY id"
    out = {}
    for k, q in queries.items():
        r = docker_exec("lakehouse-starrocks-fe", "mysql", "-h", "127.0.0.1", "-P", "9030", "-uroot",
                        "--batch", "-e", q, timeout=180)
        if r["returncode"] != 0:
            out[k] = {"error": r["stderr"][:400] or r["stdout"][:400]}
            continue
        lines = [ln for ln in r["stdout"].splitlines() if ln.strip()]
        rows = []
        for ln in lines:
            cells = [norm_cell(c) for c in ln.split("\t")]
            rows.append(cells)
        out[k] = rows
    return out


def digest(obj):
    return hashlib.sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def norm_cell(c):
    c = c.strip()
    return None if c in ("NULL", "\\N") else (int(c) if c.isdigit() else c)


def norm(row):
    return tuple(norm_cell(str(v)) if v is not None else None for v in row)


def ceph_objects(ns, full=False):
    """Resolve authoritative Iceberg metadata and verify referenced objects."""
    r = requests.get(f"{REST}/namespaces/{ns}/tables/events", timeout=15)
    r.raise_for_status()
    meta = r.json()
    mloc = meta["metadata-location"].replace("s3://", "")
    fs = s3fs.S3FileSystem(key=ENV["CEPH_ACCESS_KEY_ID"], secret=ENV["CEPH_SECRET_ACCESS_KEY"],
                           client_kwargs={"endpoint_url": RGW}, anon=False)
    result = {"metadata_location": meta["metadata-location"], "objects": []}
    with fs.open(mloc, "rb") as f:
        raw = f.read()
    result["metadata_sha256"] = hashlib.sha256(raw).hexdigest()
    result["metadata_bytes_read"] = len(raw)
    doc = json.loads(raw)
    snap_id = str(doc.get("current-snapshot-id"))
    result["current_snapshot_id"] = snap_id
    snap = next((s for s in doc.get("snapshots", []) if str(s.get("snapshot-id")) == snap_id), None)
    paths = [mloc]
    if snap:
        paths.append(snap["manifest-list"].replace("s3://", ""))
    for p in paths[1:]:
        try:
            with fs.open(p, "rb") as f:
                b = f.read()
            result["objects"].append({"path": p, "readable": True, "bytes": len(b),
                                      "sha256": hashlib.sha256(b).hexdigest() if full else None})
        except Exception as exc:
            result["objects"].append({"path": p, "readable": False, "error": type(exc).__name__})
    return result


def ch_client():
    return clickhouse_connect.get_client(host="127.0.0.1", port=int(ENV["CLICKHOUSE_HTTP_HOST_PORT"]),
                                         username=ENV["CLICKHOUSE_USER"], password=ENV["CLICKHOUSE_PASSWORD"])


def cleanup(owned):
    out = {"ownership": owned, "actions": []}
    topic = owned.get("topic", "")
    if topic.startswith("stage54c.s54d"):
        r = docker_exec("lakehouse-kafka", "/opt/kafka/bin/kafka-topics.sh",
                        "--bootstrap-server", "localhost:9092", "--delete", "--topic", topic, timeout=60)
        out["actions"].append({"resource": topic, "status": r["returncode"]})
    ns = owned.get("ns", "")
    if ns.startswith("s54d_"):
        for t in owned.get("tables", []):
            r = requests.delete(f"{REST}/namespaces/{ns}/tables/{t}", timeout=15)
            out["actions"].append({"resource": f"{ns}.{t}", "status": r.status_code})
        r = requests.delete(f"{REST}/namespaces/{ns}", timeout=15)
        out["actions"].append({"resource": ns, "status": r.status_code})
    bucket = owned.get("bucket", "")
    if bucket.startswith("s54d-"):
        fs = s3fs.S3FileSystem(key=ENV["CEPH_ACCESS_KEY_ID"], secret=ENV["CEPH_SECRET_ACCESS_KEY"],
                               client_kwargs={"endpoint_url": RGW}, anon=False)
        try:
            fs.rm(bucket)
            out["actions"].append({"resource": bucket, "status": "removed"})
        except Exception as exc:
            out["actions"].append({"resource": bucket, "status": type(exc).__name__})
    db = owned.get("db", "")
    if db.startswith("s54d_"):
        ch_client().command(f"DROP DATABASE IF EXISTS {db}")
        out["actions"].append({"resource": db, "status": "dropped"})
    cat = owned.get("catalog", "")
    if cat.startswith("s54d_"):
        r = starrocks_catalog(cat, create=False)
        out["actions"].append({"resource": cat, "status": r["returncode"]})
    out["unresolved"] = [a for a in out["actions"] if str(a["status"]) not in ("0", "200", "204", "removed", "dropped", "404")]
    return out


# ---- publication adapters (isolated copies of Stage 5.4.C real operations) --
def _end_offsets(topic):
    out = docker_exec("lakehouse-kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
                      "--bootstrap-server", "localhost:9092", "--topic", topic, "--time", "-1", timeout=60)
    res = {}
    for line in out["stdout"].splitlines():
        p = line.strip().split(":")
        if len(p) == 3 and p[0] == topic:
            try:
                res[int(p[1])] = int(p[2])
            except ValueError:
                pass
    return res


def kafka_publish(topic, cases):
    import hashlib as _h
    t0 = time.perf_counter_ns()
    docker_exec("lakehouse-kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "localhost:9092",
                "--create", "--topic", topic, "--partitions", "2", "--replication-factor", "1", timeout=60)
    desc = docker_exec("lakehouse-kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server",
                       "localhost:9092", "--describe", "--topic", topic, timeout=60)
    tid = None
    for line in desc["stdout"].splitlines():
        if "TopicId:" in line:
            tid = line.split("TopicId:")[1].split()[0]
    initial = _end_offsets(topic)
    payloads = "\n".join(str(c.get("source_partition", 0)) + ":" + json.dumps(c, sort_keys=True) for c in cases) + "\n"
    prod = docker_exec("lakehouse-kafka", "/opt/kafka/bin/kafka-console-producer.sh",
                       "--bootstrap-server", "localhost:9092", "--topic", topic,
                       "--property", "parse.key=true", "--property", "key.separator=:", input_text=payloads, timeout=120)
    final = _end_offsets(topic)
    out = []
    for line in docker_exec("lakehouse-kafka", "/opt/kafka/bin/kafka-console-consumer.sh",
                            "--bootstrap-server", "localhost:9092", "--topic", topic, "--from-beginning",
                            "--property", "print.offset=true", "--property", "print.partition=true",
                            "--max-messages", str(sum(final.values()) or len(cases)),
                            "--timeout-ms", "30000", timeout=90)["stdout"].splitlines():
        p = line.split("\t")
        if len(p) >= 3 and p[0].lower().startswith("partition:") and p[1].lower().startswith("offset:"):
            part, off = int(p[0].split(":")[1]), int(p[1].split(":")[1])
            payload = json.loads("\t".join(p[2:]))
            if off >= initial.get(part, 0):
                out.append({"partition": part, "offset": off, "event_id": payload.get("event_id"),
                            "event_fingerprint": _h.sha256(json.dumps(payload, sort_keys=True).encode()).hexdigest()})
    return {"topic": topic, "topic_id": tid, "initial_end_offsets": initial, "final_end_offsets": final,
            "new_records": out, "verified": prod["returncode"] == 0 and [r["event_id"] for r in out] == [c["event_id"] for c in cases],
            "duration_s": (time.perf_counter_ns() - t0) / 1e9}


def spark_commit(rid, ns, topic, bucket, gen):
    subprocess.run(["docker", "exec", "lakehouse-spark-master", "sh", "-c", "mkdir -p /tmp/s54c_lib"],
                   capture_output=True, timeout=30)
    for src, dst in [(STAGE53B / "contract.py", "/tmp/s54c_lib/contract.py"),
                     (STAGE53B / "common.py", "/tmp/s54c_lib/common.py"),
                     (STAGE53B / "contract_specification.json", "/tmp/s54c_lib/contract_specification.json"),
                     (STAGE54C / "scripts" / "spark_stage54c_job.py", "/tmp/s54c_job.py")]:
        cp = subprocess.run(["docker", "cp", str(src), f"lakehouse-spark-master:{dst}"], capture_output=True)
        if cp.returncode != 0:
            raise RuntimeError(f"copy failed {src}")
    env = {"S54C_RID": rid, "S54C_NS": ns, "S54C_TOPIC": topic, "S54C_BUCKET": bucket,
           "S54C_GENERATION": gen, "S54C_KEY": ENV["CEPH_ACCESS_KEY_ID"],
           "S54C_SECRET": ENV["CEPH_SECRET_ACCESS_KEY"], "PYTHONPATH": "/tmp/s54c_lib"}
    cmd = ["docker", "exec"] + sum([["-e", f"{k}={v}"] for k, v in env.items()], []) + [
        "lakehouse-spark-master", "/opt/spark/bin/spark-submit", "--master", "local[2]", "/tmp/s54c_job.py"]
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=900)
    for line in out.stdout.splitlines():
        if line.startswith("S54C_RESULT:"):
            return json.loads(line.split(":", 1)[1])
    raise RuntimeError(f"no Spark marker: {out.stdout[-500:]}")


class Serving:
    DDL = ("event_id String, case_id String, customer_id Int64, amount_cents Int64, "
           "correction_version Int64, contract_version String, publication_generation String, "
           "source_partition Int32, source_offset Int64")

    def __init__(self, db):
        self.db = db
        self.ch = ch_client()
        self.ch.command(f"CREATE DATABASE IF NOT EXISTS {db}")
        self.ch.command(f"""CREATE TABLE IF NOT EXISTS {db}.publication_ledger (
            publication_id String, generation String, contract_version String, source_offsets String,
            iceberg_table String, iceberg_snapshot_id String, persistent_digest String, serving_digest String,
            status String, reconciliation_status String, visibility_status String, failure_history String,
            created_at DateTime) ENGINE = MergeTree ORDER BY (publication_id, generation)""")
        self._ensure("serving_published")
        self._ensure("serving_initial")

    def _ensure(self, name):
        self.ch.command(f"CREATE TABLE IF NOT EXISTS {self.db}.{name} ({self.DDL}) ENGINE = MergeTree ORDER BY (event_id, case_id)")

    def ensure_staging(self, gen):
        self._ensure(ident("staging_" + gen))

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
        cols = ("event_id, case_id, customer_id, amount_cents, correction_version, contract_version, "
                "publication_generation, source_partition, source_offset")
        return [list(r) for r in self.ch.query(f"SELECT {cols} FROM {self.db}.{table} ORDER BY event_id, case_id").result_rows]

    def current_generation(self):
        rows = self.ch.query(f"SELECT generation, status, visibility_status FROM {self.db}.publication_ledger "
                             "WHERE status='PUBLISHED' ORDER BY created_at DESC, generation DESC LIMIT 1").result_rows
        return rows[0] if rows else (None, None, None)

    def ledger(self, record):
        self.ch.insert(f"{self.db}.publication_ledger", [(
            record["publication_id"], record["generation"], record["contract_version"],
            json.dumps(record["source_offsets"], sort_keys=True), record["iceberg_table"],
            record["iceberg_snapshot_id"], record["persistent_digest"], record["serving_digest"],
            record["status"], record["reconciliation_status"], record["visibility_status"],
            json.dumps(record["failure_history"], sort_keys=True), record["created_at"])], column_names=[
                "publication_id", "generation", "contract_version", "source_offsets", "iceberg_table",
                "iceberg_snapshot_id", "persistent_digest", "serving_digest", "status",
                "reconciliation_status", "visibility_status", "failure_history", "created_at"])

    def ledger_rows(self):
        return [list(r) for r in self.ch.query(
            f"SELECT publication_id, generation, status, reconciliation_status, visibility_status, "
            f"failure_history FROM {self.db}.publication_ledger ORDER BY created_at, generation").result_rows]

    def exchange(self, gen):
        self.ch.command(f"EXCHANGE TABLES {self.db}.{ident('staging_' + gen)} AND {self.db}.serving_published")

    def delete_events(self, ids):
        vals = ",".join("('" + e + "')" for e in sorted(set(ids)))
        if vals:
            self.ch.command(f"ALTER TABLE {self.db}.serving_published DELETE WHERE event_id IN ({vals})")
        return len(set(ids))


def trino_pub_outputs(ns, table="events_published"):
    conn = connect(host="127.0.0.1", port=int(ENV["TRINO_HOST_PORT"]), user="lakehouse-dq", catalog="lakehouse")
    cur = conn.cursor()
    cur.execute("SELECT event_id, case_id, customer_id, amount_cents, correction_version, contract_version, "
                f"publication_generation, source_partition, source_offset FROM lakehouse.{ns}.{table} ORDER BY event_id, case_id")
    return [list(r) for r in cur.fetchall()]
