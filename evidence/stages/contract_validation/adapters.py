"""Real service adapters for Stage 5.4.B (Kafka, Spark, Iceberg, ClickHouse, Trino, Ceph)."""
import json
import subprocess
import time

import clickhouse_connect
import requests
import s3fs
from trino.dbapi import connect

from config import BASE as ROOT, ENV, REPO, STAGE53B, docker_exec, sql_ident

LIBDIR = "/tmp/stage54a_lib"
JOBPATH = "/tmp/stage54b_job.py"

KAFKA = "lakehouse-kafka"
BOOTSTRAP = "localhost:9092"
CH_PORT = int(ENV["CLICKHOUSE_HTTP_HOST_PORT"])
TRINO_PORT = int(ENV["TRINO_HOST_PORT"])
RGW_PORT = int(ENV["CEPH_RGW_HOST_PORT"])


def produce(topic, cases):
    """Real Kafka produce + consume with partition/offset metadata."""
    t0 = time.perf_counter_ns()
    created = docker_exec(KAFKA, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", BOOTSTRAP,
                          "--create", "--topic", topic, "--partitions", "1", "--replication-factor", "1", timeout=60)
    lines = "\n".join(json.dumps(c, sort_keys=True) for c in cases) + "\n"
    prod = docker_exec(KAFKA, "/opt/kafka/bin/kafka-console-producer.sh", "--bootstrap-server",
                       BOOTSTRAP, "--topic", topic, input_text=lines, timeout=120)
    cons = docker_exec(KAFKA, "/opt/kafka/bin/kafka-console-consumer.sh", "--bootstrap-server",
                       BOOTSTRAP, "--topic", topic, "--from-beginning",
                       "--property", "print.offset=true", "--property", "print.partition=true",
                       "--max-messages", str(len(cases)), "--timeout-ms", "30000", timeout=90)
    records = []
    for line in cons["stdout"].splitlines():
        parts = line.split("\t")
        if len(parts) >= 3 and parts[0].lower().startswith("partition:") and parts[1].lower().startswith("offset:"):
            try:
                part = int(parts[0].split(":", 1)[1])
                off = int(parts[1].split(":", 1)[1])
                payload = json.loads("\t".join(parts[2:]))
                records.append({"partition": part, "offset": off, "payload": payload})
            except (ValueError, IndexError):
                continue
    return {
        "topic": topic, "produced": len(cases), "consumed_with_metadata": len(records),
        "create_rc": created["returncode"], "producer_rc": prod["returncode"],
        "consumer_rc": cons["returncode"], "records": records,
        "duration_s": round((time.perf_counter_ns() - t0) / 1e9, 6),
    }


def ensure_bucket(rid):
    b = f"s54b-{rid}".lower()
    fs = s3fs.S3FileSystem(key=ENV["CEPH_ACCESS_KEY_ID"], secret=ENV["CEPH_SECRET_ACCESS_KEY"],
                           client_kwargs={"endpoint_url": f"http://127.0.0.1:{RGW_PORT}"}, anon=False)
    if not fs.exists(b):
        fs.mkdir(b)
    return b, fs


def run_spark(rid, ns, topic, bucket, config, group, phase):
    subprocess.run(["docker", "exec", "lakehouse-spark-master", "sh", "-c", f"mkdir -p {LIBDIR}"],
                   capture_output=True, timeout=30)
    copies = [
        (STAGE53B / "contract.py", f"{LIBDIR}/contract.py"),
        (STAGE53B / "common.py", f"{LIBDIR}/common.py"),
        (STAGE53B / "contract_specification.json", f"{LIBDIR}/contract_specification.json"),
        (ROOT / "contract_validation" / "scripts" / "spark_contract_job.py", JOBPATH),
    ]
    for src, dst in copies:
        cp = subprocess.run(["docker", "cp", str(src), f"lakehouse-spark-master:{dst}"],
                            capture_output=True, text=True, timeout=60)
        if cp.returncode != 0:
            raise RuntimeError(f"docker cp failed for {src}")
    env = {
        "S54B_RID": rid, "S54B_NS": ns, "S54B_TOPIC": topic, "S54B_BUCKET": bucket,
        "S54B_CONFIG": config, "S54B_GROUP": group, "S54B_PHASE": phase,
        "S54B_CEPH_KEY": ENV["CEPH_ACCESS_KEY_ID"], "S54B_CEPH_SECRET": ENV["CEPH_SECRET_ACCESS_KEY"],
        "PYTHONPATH": LIBDIR,
    }
    t0 = time.perf_counter_ns()
    cmd = ["docker", "exec"] + sum([["-e", f"{k}={v}"] for k, v in env.items()], []) + [
        "lakehouse-spark-master", "/opt/spark/bin/spark-submit", "--master", "local[2]", JOBPATH]
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=900)
    marker = None
    for line in out.stdout.splitlines():
        if line.startswith("S54B_RESULT:"):
            marker = json.loads(line.split(":", 1)[1])
    if marker is None:
        raise RuntimeError(f"no Spark marker, rc={out.returncode}, stdout_tail={out.stdout[-800:]}, stderr_tail={out.stderr[-400:]}")
    marker["adapter_wall_s"] = round((time.perf_counter_ns() - t0) / 1e9, 6)
    marker["spark_returncode"] = out.returncode
    return marker


def serving_write(rows, rid, config):
    """Independent ClickHouse serving write, then full read-back with FINAL."""
    t0 = time.perf_counter_ns()
    db = sql_ident(f"s54b_{rid}_{config}")
    ch = clickhouse_connect.get_client(host="127.0.0.1", port=CH_PORT,
                                       username=ENV["CLICKHOUSE_USER"], password=ENV["CLICKHOUSE_PASSWORD"])
    ch.command(f"CREATE DATABASE IF NOT EXISTS {db}")
    engine = ("MergeTree ORDER BY (event_id, case_id)" if config == "C0"
              else "ReplacingMergeTree(correction_version) ORDER BY event_id")
    ch.command(f"""CREATE TABLE IF NOT EXISTS {db}.events (
        event_id String, case_id String, customer_id Int64, amount_cents Int64,
        correction_version Int64, source_partition Int32, source_offset Int64,
        contract_version String
    ) ENGINE = {engine}""")
    ch.command(f"TRUNCATE TABLE {db}.events")
    data = [(r["event_id"], r["case_id"], int(r["customer_id"]), int(r["amount_cents"]),
             int(r["correction_version"]), int(r["source_partition"]), int(r["source_offset"]),
             r["contract_version"]) for r in rows]
    if data:
        ch.insert(f"{db}.events", data,
                  column_names=["event_id", "case_id", "customer_id", "amount_cents",
                                "correction_version", "source_partition", "source_offset", "contract_version"])
    final = "" if config == "C0" else "FINAL"
    got = [list(r) for r in ch.query(
        f"SELECT event_id, case_id, customer_id, amount_cents, correction_version, source_partition, source_offset FROM {db}.events {final} ORDER BY event_id").result_rows]
    return {"database": db, "rows_inserted": len(data), "rows_retrieved": len(got),
            "full_output": got, "duration_s": round((time.perf_counter_ns() - t0) / 1e9, 6)}


def trino_verify(ns, expected_count):
    t0 = time.perf_counter_ns()
    conn = connect(host="127.0.0.1", port=TRINO_PORT, user="lakehouse-dq", catalog="lakehouse")
    cur = conn.cursor()
    cur.execute("SELECT event_id, case_id, customer_id, amount_cents, correction_version, source_partition, source_offset "
                f"FROM lakehouse.{ns}.events ORDER BY event_id")
    rows = [list(r) for r in cur.fetchall()]
    cur.execute(f'SELECT snapshot_id, committed_at FROM lakehouse.{ns}."events$snapshots"')
    snaps = [{"snapshot_id": str(r[0]), "committed_at": str(r[1])} for r in cur.fetchall()]
    return {"rows": rows, "count": len(rows), "expected_count": expected_count,
            "snapshots": snaps, "duration_s": round((time.perf_counter_ns() - t0) / 1e9, 6)}


def ceph_verify(bucket, fs, ns):
    """Verify the objects actually referenced by the Iceberg table metadata.

    The REST catalog determines the table location, so the location is read from
    the catalog rather than assumed from the Spark warehouse setting.
    """
    t0 = time.perf_counter_ns()
    resp = requests.get(f"http://127.0.0.1:18181/v1/namespaces/{ns}/tables/events", timeout=15)
    resp.raise_for_status()
    table = resp.json()
    metadata_location = table.get("metadata-location", "")
    location = table.get("location")
    if not location and metadata_location:
        parts = metadata_location.split("/")
        # strip /metadata/<file.metadata.json> to reach the table root
        location = "/".join(parts[:-2])
    parts = location.split("/")
    actual_bucket, actual_prefix = parts[2], "/".join(parts[3:])
    probe = s3fs.S3FileSystem(key=ENV["CEPH_ACCESS_KEY_ID"], secret=ENV["CEPH_SECRET_ACCESS_KEY"],
                              client_kwargs={"endpoint_url": f"http://127.0.0.1:{RGW_PORT}"}, anon=False)
    try:
        files = probe.glob(f"{actual_bucket}/{actual_prefix}/**")
    except Exception:
        files = []
    files = [f for f in files if probe.exists(f)]
    data = [f for f in files if "/data/" in f]
    metadata = [f for f in files if "/metadata/" in f]
    return {"isolated_bucket": bucket, "iceberg_location": location,
            "referenced_bucket": actual_bucket, "referenced_prefix": actual_prefix,
            "object_count": len(files), "data_objects": sorted(data),
            "metadata_objects": sorted(metadata),
            "metadata_verified": len(metadata) > 0,  # empty tables legitimately have no data objects
            "metadata_location": table.get("metadata-location"),
            "duration_s": round((time.perf_counter_ns() - t0) / 1e9, 6)}


def cleanup(bucket, fs, ns, topic, rid, config):
    out = {}
    out["kafka_topic"] = docker_exec(KAFKA, "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server",
                                     BOOTSTRAP, "--delete", "--topic", topic, timeout=60)["returncode"]
    try:
        fs.rm(bucket)
        out["ceph_bucket"] = 0
    except Exception as exc:
        out["ceph_bucket"] = f"{type(exc).__name__}: {exc}"
    out["spark_tmp"] = docker_exec("lakehouse-spark-master", "sh", "-c",
                                   "rm -rf /tmp/stage54a_lib /tmp/stage54b_job.py", timeout=30)["returncode"]
    try:
        out["iceberg_table"] = requests.delete(
            f"http://127.0.0.1:18181/v1/namespaces/{ns}/tables/events", timeout=15).status_code
        out["iceberg_namespace"] = requests.delete(
            f"http://127.0.0.1:18181/v1/namespaces/{ns}", timeout=15).status_code
    except Exception as exc:
        out["iceberg"] = f"{type(exc).__name__}: {exc}"
    return out
