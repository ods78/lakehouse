"""Real ClickHouse, Trino-over-Iceberg and Spark adapters for Stage 5.5.

No local CSV/JSON substitute is used for serving or persistence: ClickHouse is
queried through its HTTP interface, Iceberg through the shared REST catalog and
Trino, and Spark writes/reads the same REST catalog.
"""
import json
import os
import resource
import subprocess
import threading
import time
import uuid
from pathlib import Path

import clickhouse_connect
import requests
import s3fs
from trino.dbapi import connect as trino_connect

from config import (BASE, BUCKET, ENV, REPO, RGW, REST, docker_exec, ident)
from workloads import ch_hot_w5, ch_sql, merge_w5, trino_cold_w5, trino_sql

SCRIPTS = BASE / "scripts"


def db_names(rid, size):
    return {"b2": ident(f"s55_{rid}_b2_{size}"), "b3": ident(f"s55_{rid}_b3_{size}")}


def iceberg_ns(rid, size):
    return ident(f"s55_{rid}_{size}")


def ch_client(db=None):
    kwargs = dict(host="127.0.0.1", port=int(ENV["CLICKHOUSE_HTTP_HOST_PORT"]),
                  username=ENV["CLICKHOUSE_USER"], password=ENV["CLICKHOUSE_PASSWORD"])
    if db:
        kwargs["database"] = db
    return clickhouse_connect.get_client(**kwargs)


def trino_conn():
    return trino_connect(host="127.0.0.1", port=int(ENV["TRINO_HOST_PORT"]), user="lakehouse-dq",
                         catalog="lakehouse", http_scheme="http")


def _marker(text):
    for line in text.splitlines():
        if line.startswith("S55_RESULT:"):
            return json.loads(line.split(":", 1)[1])
    return None


def run_spark(script, env, timeout=2400):
    docker_exec("lakehouse-spark-master", "sh", "-c", "mkdir -p /tmp/s55", timeout=60)
    cp = subprocess.run(["docker", "cp", str(SCRIPTS / script),
                         f"lakehouse-spark-master:/tmp/s55/{script}"],
                        capture_output=True, text=True, timeout=120)
    if cp.returncode != 0:
        raise RuntimeError(f"spark script copy failed: {cp.stderr[:300]}")
    cmd = ["docker", "exec"] + sum([["-e", f"{k}={v}"] for k, v in env.items()], []) + [
        "lakehouse-spark-master", "/opt/spark/bin/spark-submit", "--master", "local[8]",
        f"/tmp/s55/{script}"]
    t0 = time.perf_counter()
    out = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    text = out.stdout + "\n" + out.stderr
    marker = _marker(out.stdout)
    if out.returncode != 0 or marker is None:
        raise RuntimeError(f"spark {script} failed rc={out.returncode}: {text[-1200:]}")
    marker["wall_s"] = round(time.perf_counter() - t0, 3)
    return marker


def _spark_env(ns):
    return {"S55_NS": ns, "S55_BUCKET": BUCKET, "S55_KEY": ENV["CEPH_ACCESS_KEY_ID"],
            "S55_SECRET": ENV["CEPH_SECRET_ACCESS_KEY"], "PYTHONPATH": "/tmp/s55"}


# ---------------------------------------------------------------------------
# loading
# ---------------------------------------------------------------------------
def load_iceberg(rid, size):
    ns = iceberg_ns(rid, size)
    docker_exec("lakehouse-spark-master", "sh", "-c", "mkdir -p /tmp/s55", timeout=60)
    for src, dst in [(BASE / "data" / f"lineorder_{size}.csv", f"/tmp/s55/fact_{size}.csv"),
                     (BASE / "data" / "customer.csv", "/tmp/s55/customer.csv"),
                     (BASE / "data" / "product.csv", "/tmp/s55/product.csv")]:
        cp = subprocess.run(["docker", "cp", str(src), f"lakehouse-spark-master:{dst}"],
                            capture_output=True, text=True, timeout=300)
        if cp.returncode != 0:
            raise RuntimeError(f"dataset copy failed: {cp.stderr[:300]}")
    env = _spark_env(ns)
    env.update({"S55_SIZE": str(size)})
    return run_spark("spark_load.py", env)


CH_FACT_DDL = """CREATE TABLE IF NOT EXISTS {db}.{table} (
    lo_orderkey Int64, lo_custkey Int32, lo_prodkey Int32, lo_orderdate Date,
    lo_quantity Int32, lo_price Decimal(12,2), lo_discount Int32, lo_year Int32,
    lo_channel String) ENGINE = MergeTree ORDER BY lo_orderkey"""
CH_DIM_DDL = [
    """CREATE TABLE IF NOT EXISTS {db}.customer (
        c_id Int32, c_name String, c_region String, c_nation String, c_mktsegment String)
        ENGINE = MergeTree ORDER BY c_id""",
    """CREATE TABLE IF NOT EXISTS {db}.product (
        p_id Int32, p_name String, p_brand String, p_category String, p_size Int32)
        ENGINE = MergeTree ORDER BY p_id""",
]


def _ch_ingest(db, table, path):
    dst = f"/tmp/s55_{table}.csv"
    cp = subprocess.run(["docker", "cp", str(path), f"lakehouse-clickhouse:{dst}"],
                        capture_output=True, text=True, timeout=300)
    if cp.returncode != 0:
        raise RuntimeError(f"CH copy failed: {cp.stderr[:300]}")
    sql = f"INSERT INTO {db}.{table} FORMAT CSVWithNames"
    cmd = ("clickhouse-client --user \"$CH_USER\" --password \"$CH_PASS\" --query " +
           json.dumps(sql) + f" < {dst}")
    r = docker_exec("lakehouse-clickhouse", "sh", "-c", cmd,
                    env={"CH_USER": ENV["CLICKHOUSE_USER"], "CH_PASS": ENV["CLICKHOUSE_PASSWORD"]},
                    timeout=900)
    if r["returncode"] != 0:
        raise RuntimeError(f"CH insert {table} failed: {(r['stderr'] or r['stdout'])[:400]}")


def load_clickhouse(rid, size):
    db = db_names(rid, size)["b2"]
    c = ch_client()
    c.command(f"CREATE DATABASE IF NOT EXISTS {db}")
    c.command(CH_FACT_DDL.format(db=db, table="lineorder"))
    for ddl in CH_DIM_DDL:
        c.command(ddl.format(db=db))
    t0 = time.perf_counter()
    _ch_ingest(db, "lineorder", BASE / "data" / f"lineorder_{size}.csv")
    fact_s = time.perf_counter() - t0
    t0 = time.perf_counter()
    _ch_ingest(db, "customer", BASE / "data" / "customer.csv")
    _ch_ingest(db, "product", BASE / "data" / "product.csv")
    dim_s = time.perf_counter() - t0
    counts = {t: c.query(f"SELECT count() FROM {db}.{t}").result_rows[0][0]
              for t in ("lineorder", "customer", "product")}
    integrity = c.query(f"SELECT count(), sum(lo_price), sum(lo_quantity) FROM {db}.lineorder").result_rows[0]
    return {"database": db, "size": size, "load_s": {"lineorder": round(fact_s, 3),
                                                     "dimensions": round(dim_s, 3)},
            "counts": counts,
            "fact_integrity": {"orderkey_count": integrity[0],
                               "price_sum": format(integrity[1], ".2f"),
                               "quantity_sum": int(integrity[2])}}


def prepare_b3_clickhouse(rid, size):
    db = db_names(rid, size)["b3"]
    c = ch_client()
    c.command(f"CREATE DATABASE IF NOT EXISTS {db}")
    c.command(CH_FACT_DDL.format(db=db, table="lineorder"))
    c.command(CH_FACT_DDL.format(db=db, table="fact_recent"))
    for ddl in CH_DIM_DDL:
        c.command(ddl.format(db=db))
    # Dimensions are the same deterministic copies; load them directly.
    _ch_ingest(db, "customer", BASE / "data" / "customer.csv")
    _ch_ingest(db, "product", BASE / "data" / "product.csv")
    return {"database": db, "size": size}


def sync_b3_recent(rid, size):
    """Actual synchronization: recent rows are read from authoritative Iceberg and
    published into the isolated ClickHouse recent representation."""
    db = db_names(rid, size)["b3"]
    ns = iceberg_ns(rid, size)
    t0 = time.perf_counter()
    cur = trino_conn().cursor()
    trino_t0 = time.perf_counter()
    cur.execute(
        "SELECT lo_orderkey, lo_custkey, lo_prodkey, lo_orderdate, lo_quantity, lo_price, "
        f"lo_discount, lo_year, lo_channel FROM lakehouse.{ns}.lineorder "
        "WHERE lo_orderdate >= DATE '2024-07-01'")
    rows = cur.fetchall()
    retrieve_s = time.perf_counter() - trino_t0
    c = ch_client(db)
    c.command(f"TRUNCATE TABLE {db}.fact_recent")
    insert_t0 = time.perf_counter()
    batch = 25_000
    cols = ["lo_orderkey", "lo_custkey", "lo_prodkey", "lo_orderdate", "lo_quantity",
            "lo_price", "lo_discount", "lo_year", "lo_channel"]
    for i in range(0, len(rows), batch):
        c.insert(f"{db}.fact_recent", [list(r) for r in rows[i:i + batch]], column_names=cols)
    insert_s = time.perf_counter() - insert_t0
    count = c.query(f"SELECT count() FROM {db}.fact_recent").result_rows[0][0]
    return {"database": db, "namespace": ns, "rows": len(rows), "inserted": count,
            "retrieval_s": round(retrieve_s, 3), "insert_s": round(insert_s, 3),
            "sync_s": round(time.perf_counter() - t0, 3),
            "source": f"lakehouse.{ns}.lineorder WHERE lo_orderdate >= DATE '2024-07-01'"}


# ---------------------------------------------------------------------------
# query execution
# ---------------------------------------------------------------------------
def _ch_query(client, sql):
    qid = "s55" + uuid.uuid4().hex[:18]
    t0 = time.perf_counter()
    res = client.query(sql, settings={"query_id": qid})
    rows = [list(r) for r in res.result_rows]
    client_s = time.perf_counter() - t0
    summary = res.summary or {}
    return {"rows": rows, "client_s": client_s,
            "engine_s": int(summary.get("elapsed_ns", 0)) / 1e9,
            "read_rows": int(summary.get("read_rows", 0) or 0),
            "read_bytes": int(summary.get("read_bytes", 0) or 0),
            "query_id": qid}


def _trino_query(cur, sql):
    t0 = time.perf_counter()
    cur.execute(sql)
    rows = [list(r) for r in cur.fetchall()]
    client_s = time.perf_counter() - t0
    st = cur.stats or {}
    return {"rows": rows, "client_s": client_s,
            "engine_s": st.get("elapsedTimeMillis", 0) / 1000.0,
            "cpu_s": st.get("cpuTimeMillis", 0) / 1000.0,
            "wall_s": st.get("wallTimeMillis", 0) / 1000.0,
            "read_rows": st.get("processedRows", 0),
            "read_bytes": st.get("physicalInputBytes", 0),
            "peak_memory_bytes": st.get("peakMemoryBytes", 0),
            "query_id": st.get("queryId")}


class Worker:
    """Per-virtual-user connection holder.  Clients are created lazily so a
    concurrency worker only pays for the engines its configuration uses."""

    def __init__(self, rid, size):
        self.rid = rid
        self.size = size
        self.dbs = db_names(rid, size)
        self.ns = iceberg_ns(rid, size)
        self._ch = {}
        self._trino = None

    def ch(self, db):
        if db not in self._ch:
            self._ch[db] = ch_client(db)
        return self._ch[db]

    def trino(self):
        if self._trino is None:
            self._trino = trino_conn()
            self._trino_cursor = self._trino.cursor()
        return self._trino_cursor

    def execute(self, config, cls):
        if config == "B1":
            r = _trino_query(self.trino(), trino_sql(self.ns, cls))
            return {"rows": r["rows"], "client_s": r["client_s"], "engine_s": r["engine_s"],
                    "read_rows": r["read_rows"], "read_bytes": r["read_bytes"],
                    "query_ids": [r["query_id"]], "parts": {"trino": r}}
        if config == "B2":
            r = _ch_query(self.ch(self.dbs["b2"]), ch_sql(self.dbs["b2"], cls))
            return {"rows": r["rows"], "client_s": r["client_s"], "engine_s": r["engine_s"],
                    "read_rows": r["read_rows"], "read_bytes": r["read_bytes"],
                    "query_ids": [r["query_id"]], "parts": {"clickhouse": r}}
        if config == "B3":
            if cls in ("W1", "W3"):
                r = _ch_query(self.ch(self.dbs["b3"]),
                              ch_sql(self.dbs["b3"], cls, fact_table="fact_recent", recent_only=True))
                return {"rows": r["rows"], "client_s": r["client_s"], "engine_s": r["engine_s"],
                        "read_rows": r["read_rows"], "read_bytes": r["read_bytes"],
                        "query_ids": [r["query_id"]], "parts": {"clickhouse_hot": r}}
            if cls in ("W2", "W4"):
                r = _trino_query(self.trino(), trino_sql(self.ns, cls, cold_only=True))
                return {"rows": r["rows"], "client_s": r["client_s"], "engine_s": r["engine_s"],
                        "read_rows": r["read_rows"], "read_bytes": r["read_bytes"],
                        "query_ids": [r["query_id"]], "parts": {"trino_cold": r}}
            if cls == "W5":
                hot = _ch_query(self.ch(self.dbs["b3"]), ch_hot_w5(self.dbs["b3"]))
                cold = _trino_query(self.trino(), trino_cold_w5(self.ns))
                rows = merge_w5(hot["rows"], cold["rows"])
                return {"rows": rows,
                        "client_s": hot["client_s"] + cold["client_s"],
                        "engine_s": hot["engine_s"] + cold["engine_s"],
                        "read_rows": hot["read_rows"] + cold["read_rows"],
                        "read_bytes": hot["read_bytes"] + cold["read_bytes"],
                        "query_ids": [hot["query_id"], cold["query_id"]],
                        "parts": {"clickhouse_hot": hot, "trino_cold": cold}}
        raise ValueError((config, cls))

    def close(self):
        for c in self._ch.values():
            try:
                c.close()
            except Exception:  # noqa: BLE001
                pass
        if self._trino is not None:
            try:
                self._trino.close()
            except Exception:  # noqa: BLE001
                pass


# ---------------------------------------------------------------------------
# integrity, storage and verification
# ---------------------------------------------------------------------------
def ch_counts(db):
    c = ch_client()
    counts = {t: c.query(f"SELECT count() FROM {db}.{t}").result_rows[0][0]
              for t in ("lineorder", "customer", "product")}
    return counts


def ch_storage(db):
    c = ch_client()
    rows = c.query(
        "SELECT table, sum(bytes_on_disk), sum(rows), count() FROM system.parts "
        "WHERE active AND database = %(db)s GROUP BY table ORDER BY table",
        parameters={"db": db}).result_rows
    tables = {r[0]: {"bytes_on_disk": int(r[1]), "rows": int(r[2]), "parts": int(r[3])} for r in rows}
    return {"database": db, "tables": tables, "total_bytes": sum(v["bytes_on_disk"] for v in tables.values())}


def ceph_storage(ns):
    fs = s3fs.S3FileSystem(key=ENV["CEPH_ACCESS_KEY_ID"], secret=ENV["CEPH_SECRET_ACCESS_KEY"],
                           client_kwargs={"endpoint_url": RGW}, anon=False)
    prefix = f"{BUCKET}/warehouse/{ns}"
    total = 0
    n = 0
    for path in fs.find(prefix):
        try:
            total += fs.info(path)["size"]
            n += 1
        except Exception:  # noqa: BLE001
            pass
    return {"prefix": f"s3://{prefix}", "objects": n, "logical_bytes": total}


def icberg_rest_metadata(ns, table="lineorder"):
    return requests.get(f"{REST}/namespaces/{ns}/tables/{table}", timeout=20).json()


def iceberg_counts(ns):
    cur = trino_conn().cursor()
    counts = {}
    for t in ("lineorder", "customer", "product"):
        cur.execute(f"SELECT count(*) FROM lakehouse.{ns}.{t}")
        counts[t] = cur.fetchone()[0]
    return counts


# ---------------------------------------------------------------------------
# host / container resource sampling
# ---------------------------------------------------------------------------
SERVICE_MAP = {
    "B1": ["lakehouse-trino", "lakehouse-iceberg-rest", "lakehouse-ceph-rgw",
           "lakehouse-ceph-osd", "lakehouse-ceph-mon"],
    "B2": ["lakehouse-clickhouse"],
    "B3": ["lakehouse-trino", "lakehouse-iceberg-rest", "lakehouse-ceph-rgw",
           "lakehouse-ceph-osd", "lakehouse-ceph-mon", "lakehouse-clickhouse"],
}


def _parse_bytes(text):
    text = text.strip()
    if not text or text in ("--", "N/A"):
        return 0
    units = {"B": 1, "kB": 1e3, "KB": 1e3, "KiB": 1024, "MB": 1e6, "MiB": 1024 ** 2,
             "GB": 1e9, "GiB": 1024 ** 3, "TB": 1e12, "TiB": 1024 ** 4}
    for unit in sorted(units, key=len, reverse=True):
        if text.endswith(unit):
            try:
                return float(text[:-len(unit)]) * units[unit]
            except ValueError:
                return 0
    try:
        return float(text)
    except ValueError:
        return 0


def _parse_pair(text):
    parts = text.split("/")
    return _parse_bytes(parts[0]), _parse_bytes(parts[1]) if len(parts) > 1 else 0


class ResourceSampler:
    def __init__(self, config, interval=1.0):
        self.containers = SERVICE_MAP[config]
        self.interval = interval
        self.samples = []
        self._stop = threading.Event()
        self._thread = None
        self.load0 = os.getloadavg()
        self.mem_available0 = _mem_available()

    def _sample(self):
        cmd = ["docker", "stats", "--no-stream", "--format", "{{json .}}"] + self.containers
        cp = subprocess.run(cmd, capture_output=True, text=True, timeout=30)
        rows = []
        for line in cp.stdout.splitlines():
            try:
                d = json.loads(line)
            except Exception:  # noqa: BLE001
                continue
            cpu = float(str(d.get("CPUPerc", "0%")).strip("%") or 0)
            mem_used, mem_limit = _parse_pair(d.get("MemUsage", "0B / 0B"))
            net_in, net_out = _parse_pair(d.get("NetIO", "0B / 0B"))
            blk_read, blk_write = _parse_pair(d.get("BlockIO", "0B / 0B"))
            rows.append({"name": d.get("Name"), "cpu_percent": cpu,
                         "mem_used_bytes": mem_used, "mem_limit_bytes": mem_limit,
                         "net_in_bytes": net_in, "net_out_bytes": net_out,
                         "blk_read_bytes": blk_read, "blk_write_bytes": blk_write,
                         "pids": int(d.get("PIDs", 0) or 0)})
        return rows

    def _loop(self):
        while not self._stop.is_set():
            t0 = time.perf_counter()
            try:
                rows = self._sample()
            except Exception as exc:  # noqa: BLE001
                rows = [{"error": f"{type(exc).__name__}: {exc}"}]
            self.samples.append({"t_s": round(time.perf_counter() - self.start, 3), "rows": rows})
            self._stop.wait(max(0.05, self.interval - (time.perf_counter() - t0)))

    def start(self):
        self.start = time.perf_counter()
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=5)
        self.stop_t = time.perf_counter() - self.start
        return self.summarize()

    def summarize(self):
        # CPU-seconds are integrated over the observed sample timestamps rather than
        # assuming a fixed interval, because `docker stats` latency varies.
        times = [s["t_s"] for s in self.samples]
        per = {}
        for idx, sample in enumerate(self.samples):
            dt = (times[idx + 1] - times[idx]) if idx + 1 < len(times) else \
                max(0.0, self.stop_t - times[idx])
            for row in sample["rows"]:
                if "name" not in row:
                    continue
                cur = per.setdefault(row["name"], {
                    "samples": 0, "cpu_percent_sum": 0.0, "cpu_percent_max": 0.0,
                    "cpu_seconds": 0.0, "dt_sum": 0.0,
                    "mem_used_max": 0, "mem_used_sum": 0,
                    "net_in_first": None, "net_out_first": None,
                    "blk_read_first": None, "blk_write_first": None,
                    "net_in_last": 0, "net_out_last": 0,
                    "blk_read_last": 0, "blk_write_last": 0, "pids_max": 0})
                cur["samples"] += 1
                cur["cpu_percent_sum"] += row["cpu_percent"]
                cur["cpu_percent_max"] = max(cur["cpu_percent_max"], row["cpu_percent"])
                cur["cpu_seconds"] += row["cpu_percent"] / 100.0 * dt
                cur["dt_sum"] += dt
                cur["mem_used_max"] = max(cur["mem_used_max"], row["mem_used_bytes"])
                cur["mem_used_sum"] += row["mem_used_bytes"]
                for key, field in (("net_in_first", "net_in_bytes"),
                                   ("net_out_first", "net_out_bytes"),
                                   ("blk_read_first", "blk_read_bytes"),
                                   ("blk_write_first", "blk_write_bytes")):
                    if cur[key] is None:
                        cur[key] = row[field]
                cur["net_in_last"] = row["net_in_bytes"]
                cur["net_out_last"] = row["net_out_bytes"]
                cur["blk_read_last"] = row["blk_read_bytes"]
                cur["blk_write_last"] = row["blk_write_bytes"]
                cur["pids_max"] = max(cur["pids_max"], row["pids"])
        out = {}
        for name, v in per.items():
            n = max(1, v["samples"])
            out[name] = {
                "samples": v["samples"],
                "sampled_seconds": round(v["dt_sum"], 3),
                "cpu_percent_mean": round(v["cpu_percent_sum"] / n, 2),
                "cpu_percent_max": round(v["cpu_percent_max"], 2),
                "cpu_seconds_integrated": round(v["cpu_seconds"], 3),
                "mem_used_mean_bytes": int(v["mem_used_sum"] / n),
                "mem_used_max_bytes": int(v["mem_used_max"]),
                "net_in_delta_bytes": int(max(0, v["net_in_last"] - (v["net_in_first"] or 0))),
                "net_out_delta_bytes": int(max(0, v["net_out_last"] - (v["net_out_first"] or 0))),
                "blk_read_delta_bytes": int(max(0, v["blk_read_last"] - (v["blk_read_first"] or 0))),
                "blk_write_delta_bytes": int(max(0, v["blk_write_last"] - (v["blk_write_first"] or 0))),
                "net_in_cumulative_bytes": int(v["net_in_last"]),
                "net_out_cumulative_bytes": int(v["net_out_last"]),
                "pids_max": v["pids_max"],
                "counter_note": "delta = last minus first observation within this run; "
                                "cumulative counters start at container creation",
            }
        return {"samples": len(self.samples), "sampling_interval_s": self.interval,
                "observed_sampling_wall_s": round(times[-1] - times[0], 3) if len(times) > 1 else 0,
                "containers": out,
                "host_load_start": self.load0, "host_load_end": os.getloadavg(),
                "host_mem_available_start": self.mem_available0,
                "host_mem_available_end": _mem_available(),
                "raw_samples": self.samples}


def _mem_available():
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemAvailable:"):
            return int(line.split()[1]) * 1024
    return 0


def client_cpu():
    r = resource.getrusage(resource.RUSAGE_SELF)
    return {"user_s": round(r.ru_utime, 3), "system_s": round(r.ru_stime, 3),
            "max_rss_kb": r.ru_maxrss}


def cleanup(rid, sizes):
    out = {"actions": []}
    for size in sizes:
        ns = iceberg_ns(rid, size)
        try:
            tables = requests.get(f"{REST}/namespaces/{ns}/tables", timeout=20).json().get("identifiers", [])
            for t in tables:
                name = t.get("name")
                r = requests.delete(f"{REST}/namespaces/{ns}/tables/{name}", timeout=30)
                out["actions"].append({"resource": f"{ns}.{name}", "status": r.status_code})
            r = requests.delete(f"{REST}/namespaces/{ns}", timeout=30)
            out["actions"].append({"resource": ns, "status": r.status_code})
        except Exception as exc:  # noqa: BLE001
            out["actions"].append({"resource": ns, "status": f"{type(exc).__name__}: {exc}"})
        for db in db_names(rid, size).values():
            try:
                ch_client().command(f"DROP DATABASE IF EXISTS {db}")
                out["actions"].append({"resource": db, "status": "dropped"})
            except Exception as exc:  # noqa: BLE001
                out["actions"].append({"resource": db, "status": f"{type(exc).__name__}: {exc}"})
    return out
