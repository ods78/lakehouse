#!/usr/bin/env python3
"""Comparative LakeHouse benchmark: speed, ingest, load, infrastructure, resilience.

Phases
------
1. canonical dataset  : deterministic 100k lineorder / 10k customer / 2k product
2. load               : same CSVs into ClickHouse, Trino/Iceberg, StarRocks
3. query latency      : 5 analytical SQL queries x 3 engines (1 warmup + 5 runs),
                        with result fingerprints to verify cross-engine correctness
4. cdc_ingest         : 50k rows SQL Server -> Debezium -> Kafka, sampled offsets
5. bulk_insert        : ClickHouse direct insert throughput (comparison baseline)
6. concurrent_load    : k6 ramping VUs 10 -> 50 -> 100 against ClickHouse HTTP
7. infrastructure     : docker stats + host CPU sampling during the k6 load
8. storage            : S3 PUT/GET throughput for an 8 MiB object
9. resilience         : ClickHouse restart under continuous load via HAProxy

Writes benchmarks/comparative_results.json. Report generator: generate_benchmark_report.py
"""
import csv
import datetime
import hashlib
import json
import pathlib
import random
import shlex
import statistics
import subprocess
import sys
import threading
import time
import urllib.request

import clickhouse_connect
import pymysql
from trino.dbapi import connect as trino_connect

ROOT = pathlib.Path(__file__).resolve().parents[1]
OUT = pathlib.Path(__file__).with_name("comparative_results.json")
DATA = pathlib.Path("/tmp/opencode/benchdata")
DATA.mkdir(parents=True, exist_ok=True)


def load_env():
    env = {}
    for line in (ROOT / ".env").read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip()
    return env


ENV = load_env()


def ev(k, d=""):
    return ENV.get(k, d)


def sh(cmd, timeout=300, shell=False):
    try:
        p = subprocess.run(cmd, shell=shell, capture_output=True, text=True, timeout=timeout)
        return p.returncode, (p.stdout or "").strip(), (p.stderr or "").strip()
    except subprocess.TimeoutExpired:
        return 124, "", "timeout after %ss" % timeout
    except Exception as exc:  # noqa: BLE001
        return 1, "", str(exc)


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


R = {
    "generated_at": now(),
    "dataset": {"lineorder_rows": 100000, "customer_rows": 10000, "product_rows": 2000, "seed": 42},
    "method": "canonical dataset in all engines; 1 warmup + 5 measured runs per query per engine",
    "phases": {},
}


def phase(name, fn):
    print("\n=== %s ===" % name, flush=True)
    t0 = time.perf_counter()
    try:
        result = fn()
        R["phases"][name] = result
        print("--- %s done in %.1fs ---" % (name, time.perf_counter() - t0), flush=True)
    except Exception as exc:  # noqa: BLE001
        R["phases"][name] = {"error": "%s: %s" % (type(exc).__name__, exc)}
        print("!!! %s FAILED: %s" % (name, exc), flush=True)


# ---------------------------------------------------------------------------
# 1. canonical dataset
# ---------------------------------------------------------------------------
def gen_dataset():
    random.seed(42)
    regions = ["AMERICA", "EUROPE", "ASIA", "AFRICA"]
    nations = ["US", "DE", "FR", "CN", "IN", "BR", "JP", "GB", "IT", "CA",
               "AU", "NL", "ES", "SE", "MX", "ZA", "KR", "PL", "NO", "AE"]
    segments = ["BUILDING", "AUTOMOBILE", "FURNITURE", "MACHINERY", "HOUSEHOLD"]
    cats = ["Books", "Home", "Sports", "Electronics", "Toys", "Jewelry", "Garden", "Auto"]
    brands = ["B%02d" % i for i in range(1, 21)]

    with (DATA / "customer.csv").open("w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        for i in range(1, 10001):
            w.writerow([i, regions[i % 4], nations[i % 20], segments[i % 5]])
    with (DATA / "product.csv").open("w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        for i in range(1, 2001):
            w.writerow([i, cats[i % 8], brands[i % 20]])
    with (DATA / "lineorder.csv").open("w", newline="") as f:
        w = csv.writer(f, lineterminator="\n")
        for j in range(1, 100001):
            w.writerow([
                j, random.randint(1, 10000), random.randint(1, 2000),
                2020 + j % 5, random.randint(1, 50),
                round(random.uniform(10, 1000), 2), random.randint(0, 7),
            ])
    return {p.name: p.stat().st_size for p in sorted(DATA.glob("*.csv"))}


# ---------------------------------------------------------------------------
# 2. loading the same data into every engine
# ---------------------------------------------------------------------------
DDL = {
    "clickhouse": [
        "CREATE DATABASE IF NOT EXISTS benchcmp",
        "DROP TABLE IF EXISTS benchcmp.lineorder",
        "CREATE TABLE benchcmp.lineorder (lo_orderkey UInt64, lo_custkey UInt32, lo_prodkey UInt32, "
        "lo_year UInt16, lo_quantity UInt16, lo_price Float64, lo_discount UInt8) ENGINE=MergeTree ORDER BY lo_orderkey",
        "DROP TABLE IF EXISTS benchcmp.customer",
        "CREATE TABLE benchcmp.customer (c_id UInt32, c_region String, c_nation String, c_mktsegment String) "
        "ENGINE=MergeTree ORDER BY c_id",
        "DROP TABLE IF EXISTS benchcmp.product",
        "CREATE TABLE benchcmp.product (p_id UInt32, p_category String, p_brand String) ENGINE=MergeTree ORDER BY p_id",
    ],
    "starrocks": [
        "CREATE DATABASE IF NOT EXISTS benchcmp",
        "DROP TABLE IF EXISTS benchcmp.lineorder",
        "CREATE TABLE benchcmp.lineorder (lo_orderkey INT, lo_custkey INT, lo_prodkey INT, lo_year INT, "
        "lo_quantity INT, lo_price DOUBLE, lo_discount INT) DUPLICATE KEY(lo_orderkey) "
        "DISTRIBUTED BY HASH(lo_orderkey) BUCKETS 4 PROPERTIES('replication_num'='1')",
        "DROP TABLE IF EXISTS benchcmp.customer",
        "CREATE TABLE benchcmp.customer (c_id INT, c_region VARCHAR(32), c_nation VARCHAR(16), c_mktsegment VARCHAR(32)) "
        "DUPLICATE KEY(c_id) DISTRIBUTED BY HASH(c_id) BUCKETS 4 PROPERTIES('replication_num'='1')",
        "DROP TABLE IF EXISTS benchcmp.product",
        "CREATE TABLE benchcmp.product (p_id INT, p_category VARCHAR(32), p_brand VARCHAR(16)) "
        "DUPLICATE KEY(p_id) DISTRIBUTED BY HASH(p_id) BUCKETS 4 PROPERTIES('replication_num'='1')",
    ],
}


def load_clickhouse():
    user, pw = ev("CLICKHOUSE_USER", "dwh"), ev("CLICKHOUSE_PASSWORD")
    for name in ("lineorder", "customer", "product"):
        sh(["docker", "cp", str(DATA / (name + ".csv")), "lakehouse-clickhouse:/tmp/bench_%s.csv" % name], timeout=60)
    rc, out, err = dexec_ch("; ".join(DDL["clickhouse"]), timeout=120)
    if rc != 0:
        raise RuntimeError("DDL failed: " + (err or out)[:300])
    timings = {}
    for name in ("lineorder", "customer", "product"):
        t0 = time.perf_counter()
        rc, out, err = sh([
            "docker", "exec", "lakehouse-clickhouse", "sh", "-c",
            "clickhouse-client --user %s --password %s --query %s < /tmp/bench_%s.csv" %
            (shlex.quote(user), shlex.quote(pw), shlex.quote("INSERT INTO benchcmp.%s FORMAT CSV" % name), name),
        ], timeout=300)
        timings[name] = round(time.perf_counter() - t0, 2)
        if rc != 0:
            raise RuntimeError("CH load %s failed: %s" % (name, (err or out)[:300]))
    client = ch_client()
    counts = {n: client.query("SELECT count() FROM benchcmp.%s" % n).result_rows[0][0]
              for n in ("lineorder", "customer", "product")}
    return {"load_s": timings, "rows": counts}


def dexec_ch(sql, timeout=120):
    return sh(["docker", "exec", "lakehouse-clickhouse", "sh", "-c",
               "clickhouse-client --user %s --password %s --multiquery --query %s" %
               (shlex.quote(ev("CLICKHOUSE_USER", "dwh")), shlex.quote(ev("CLICKHOUSE_PASSWORD")), shlex.quote(sql))],
              timeout=timeout)


def ch_client():
    return clickhouse_connect.get_client(
        host="localhost", port=int(ev("CLICKHOUSE_HTTP_HOST_PORT", "18123")),
        username=ev("CLICKHOUSE_USER", "dwh"), password=ev("CLICKHOUSE_PASSWORD"), database="benchcmp")


SPARK_LOAD = '''from pyspark.sql import SparkSession
import os, time
spark = (SparkSession.builder.appName("benchcmp-load")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lakehouse.type", "rest")
    .config("spark.sql.catalog.lakehouse.uri", "http://iceberg-rest:8181")
    .config("spark.sql.catalog.lakehouse.warehouse", "s3://lake-iceberg/warehouse")
    .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.sql.catalog.lakehouse.s3.endpoint", "http://ceph-rgw:8080")
    .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
    .config("spark.sql.catalog.lakehouse.s3.access-key-id", os.environ["CEPH_ACCESS_KEY_ID"])
    .config("spark.sql.catalog.lakehouse.s3.secret-access-key", os.environ["CEPH_SECRET_ACCESS_KEY"])
    .config("spark.sql.catalog.lakehouse.client.region", "us-east-1")
    .config("spark.sql.shuffle.partitions", "8").getOrCreate())
spark.sql("CREATE NAMESPACE IF NOT EXISTS lakehouse.benchcmp")
schemas = {
    "lineorder": "lo_orderkey INT, lo_custkey INT, lo_prodkey INT, lo_year INT, lo_quantity INT, lo_price DOUBLE, lo_discount INT",
    "customer": "c_id INT, c_region STRING, c_nation STRING, c_mktsegment STRING",
    "product": "p_id INT, p_category STRING, p_brand STRING",
}
for name, schema in schemas.items():
    t0 = time.perf_counter()
    df = spark.read.schema(schema).csv("file:///tmp/bench_%s.csv" % name)
    df.writeTo("lakehouse.benchcmp.%s" % name).using("iceberg").createOrReplace()
    print("LOAD %s %.2f" % (name, time.perf_counter() - t0))
    print("COUNT %s %d" % (name, spark.table("lakehouse.benchcmp.%s" % name).count()))
spark.stop()
'''


def load_iceberg():
    job = pathlib.Path("/tmp/opencode/bench_iceberg_load.py")
    job.write_text(SPARK_LOAD)
    for name in ("lineorder", "customer", "product"):
        sh(["docker", "cp", str(DATA / (name + ".csv")), "lakehouse-spark-master:/tmp/bench_%s.csv" % name], timeout=60)
    sh(["docker", "cp", str(job), "lakehouse-spark-master:/tmp/bench_iceberg_load.py"], timeout=30)
    env_args = ("-e CEPH_ACCESS_KEY_ID=" + shlex.quote(ev("CEPH_ACCESS_KEY_ID")) + " "
                "-e CEPH_SECRET_ACCESS_KEY=" + shlex.quote(ev("CEPH_SECRET_ACCESS_KEY")))
    rc, out, err = sh(["docker", "exec"] + env_args.split() + [
        "lakehouse-spark-master", "/opt/spark/bin/spark-submit", "--master", "local[*]",
        "/tmp/bench_iceberg_load.py"], timeout=600)
    text = out + "\n" + err
    loads = {line.split()[1]: float(line.split()[2]) for line in text.splitlines() if line.startswith("LOAD ")}
    counts = {line.split()[1]: int(line.split()[2]) for line in text.splitlines() if line.startswith("COUNT ")}
    if rc != 0 or not loads:
        raise RuntimeError("Spark load failed: " + text[-500:])
    return {"load_s": {k: round(v, 2) for k, v in loads.items()}, "rows": counts}


def pg(database="benchcmp"):
    return pymysql.connect(host="localhost", port=int(ev("STARROCKS_MYSQL_HOST_PORT", "19030")),
                           user="root", password="", database=database, autocommit=True)


def load_starrocks():
    conn = pg(database=None)  # database is created by the first DDL statement
    cur = conn.cursor()
    for stmt in DDL["starrocks"]:
        cur.execute(stmt)
    cur.close()
    conn.close()
    timings = {}
    for name in ("lineorder", "customer", "product"):
        t0 = time.perf_counter()
        cmd = (
            "docker run --rm --network lakehouse -v %s:/data curlimages/curl:latest "
            "-s -L --location-trusted -u root: -H 'Expect: 100-continue' -H 'label: benchcmp_%s_%d' "
            "-H 'format: CSV' -H 'column_separator:,' -T /data/%s.csv "
            "http://starrocks-fe:8030/api/benchcmp/%s/_stream_load"
            % (shlex.quote(str(DATA)), name, int(time.time() * 1000) % 100000000, name, name)
        )
        rc, out, err = sh(cmd, timeout=300, shell=True)
        timings[name] = round(time.perf_counter() - t0, 2)
        try:
            status = json.loads(out).get("Status")
        except Exception:  # noqa: BLE001
            status = out[:100] or err[:100]
        if rc != 0 or status != "Success":
            raise RuntimeError("SR stream load %s failed: %s" % (name, status))
    conn = pg()
    cur = conn.cursor()
    counts = {}
    for name in ("lineorder", "customer", "product"):
        cur.execute("SELECT count(*) FROM %s" % name)
        counts[name] = cur.fetchone()[0]
    cur.close()
    conn.close()
    return {"load_s": timings, "rows": counts}


# ---------------------------------------------------------------------------
# 3. query latency + cross-engine correctness
# ---------------------------------------------------------------------------
QUERIES = {
    "Q1_agg_year": "SELECT lo_year, count() AS orders, round(sum(lo_price),2) AS revenue "
                   "FROM lineorder GROUP BY lo_year ORDER BY lo_year",
    "Q2_join_region": "SELECT c.c_region, count() AS orders, round(sum(l.lo_price),2) AS revenue "
                      "FROM lineorder l JOIN customer c ON l.lo_custkey = c.c_id "
                      "GROUP BY c.c_region ORDER BY revenue DESC",
    "Q3_three_join": "SELECT c.c_region, p.p_category, count() AS orders, round(sum(l.lo_price),2) AS revenue "
                     "FROM lineorder l JOIN customer c ON l.lo_custkey = c.c_id "
                     "JOIN product p ON l.lo_prodkey = p.p_id WHERE l.lo_quantity BETWEEN 10 AND 40 "
                     "GROUP BY c.c_region, p.p_category ORDER BY revenue DESC",
    "Q4_window_topn": "SELECT region, nation, revenue FROM (SELECT c.c_region AS region, c.c_nation AS nation, "
                      "round(sum(l.lo_price),2) AS revenue, ROW_NUMBER() OVER (PARTITION BY c.c_region "
                      "ORDER BY sum(l.lo_price) DESC) AS rn FROM lineorder l JOIN customer c "
                      "ON l.lo_custkey = c.c_id GROUP BY c.c_region, c.c_nation) t WHERE rn <= 3 ORDER BY region, rn",
    "Q5_distinct_segment": "SELECT c.c_mktsegment, count(DISTINCT l.lo_custkey) AS buyers, count() AS orders, "
                           "round(sum(l.lo_discount * l.lo_price),2) AS disc_value "
                           "FROM lineorder l JOIN customer c ON l.lo_custkey = c.c_id WHERE l.lo_discount >= 2 "
                           "GROUP BY c.c_mktsegment ORDER BY c.c_mktsegment",
}
REPEATS = 5


def normalize(rows):
    out = []
    for row in rows:
        cells = []
        for v in row:
            if isinstance(v, bool):
                cells.append(str(v))
            elif isinstance(v, (int, float)) or hasattr(v, "as_tuple"):
                cells.append("%.4f" % float(v))
            else:
                cells.append(str(v))
        out.append("|".join(cells))
    return hashlib.sha256("\n".join(sorted(out)).encode()).hexdigest()[:16]


def run_queries():
    engines = {
        "clickhouse": (ch_client(), lambda c, s: c.query(s).result_rows),
        "trino": (trino_connect(host="localhost", port=int(ev("TRINO_HOST_PORT", "18430")), user="admin",
                                catalog="lakehouse", schema="benchcmp", http_scheme="http"),
                  lambda c, s: _trino_rows(c, s)),
        "starrocks": (pg(), lambda c, s: _sr_rows(c, s)),
    }
    table = {}
    for qname, sql in QUERIES.items():
        table[qname] = {}
        for ename, (conn, runner) in engines.items():
            runner(conn, sql)  # warmup
            times, rows = [], None
            for _ in range(REPEATS):
                t0 = time.perf_counter()
                rows = runner(conn, sql)
                times.append(time.perf_counter() - t0)
            times.sort()
            table[qname][ename] = {
                "min_s": round(times[0], 4),
                "median_s": round(statistics.median(times), 4),
                "p95_s": round(times[min(len(times) - 1, int(0.95 * len(times)))], 4),
                "max_s": round(times[-1], 4),
                "rows": len(rows),
                "fingerprint": normalize(rows),
            }
        speeds = {e: round(table[qname][e]["median_s"], 4) for e in engines}
        fastest = min(speeds, key=speeds.get)
        slowest = max(speeds, key=speeds.get)
        table[qname]["_comparison"] = {
            "fastest": fastest,
            "speedup_vs_slowest": round(speeds[slowest] / speeds[fastest], 2) if speeds[fastest] else None,
        }
        fps = {e: table[qname][e]["fingerprint"] for e in engines}
        table[qname]["_correct"] = len(set(fps.values())) == 1
    for conn, _ in engines.values():
        try:
            conn.close()
        except Exception:  # noqa: BLE001
            pass
    return {"queries": table, "repeats": REPEATS, "warmup": 1}


def _trino_rows(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    return cur.fetchall()


def _sr_rows(conn, sql):
    cur = conn.cursor()
    cur.execute(sql)
    return cur.fetchall()


# ---------------------------------------------------------------------------
# 4. CDC ingest
# ---------------------------------------------------------------------------
TOPIC = "lakehouse.lakehouse_src.dbo.customers"


def kafka_offset():
    rc, out, _ = sh(["docker", "exec", "lakehouse-kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
                     "--bootstrap-server", "localhost:9092", "--topic", TOPIC, "--time", "-1"], timeout=40)
    for line in out.splitlines():
        parts = line.split(":")
        if len(parts) == 3 and parts[-1].isdigit():
            return int(parts[-1])
    return None


def cdc_ingest():
    n = 50000
    start = kafka_offset()
    if start is None:
        raise RuntimeError("cannot read Kafka end offset")
    pw = ev("MSSQL_SA_PASSWORD")
    sql = ("USE lakehouse_src; SET NOCOUNT ON; "
           "IF OBJECT_ID('tempdb..#n') IS NOT NULL DROP TABLE #n; CREATE TABLE #n (n INT PRIMARY KEY); "
           "INSERT #n VALUES (1); WHILE (SELECT MAX(n) FROM #n) < %d "
           "INSERT #n SELECT n + (SELECT MAX(n) FROM #n) FROM #n; DELETE FROM #n WHERE n > %d; "
           "INSERT INTO dbo.customers (name,email,city) SELECT 'CDCLOAD'+CAST(n AS varchar(10)), "
           "'cdc'+CAST(n AS varchar(10))+'@example.com', 'TestCity' FROM #n; DROP TABLE #n;" % (n, n))
    t0 = time.perf_counter()
    rc, out, err = sh(["docker", "exec", "lakehouse-mssql", "/opt/mssql-tools18/bin/sqlcmd",
                       "-C", "-S", "localhost", "-U", "sa", "-P", pw, "-Q", sql], timeout=600)
    insert_s = time.perf_counter() - t0
    if rc != 0:
        raise RuntimeError("MSSQL insert failed: " + (err or out)[:300])
    timeline, first_at, done_at = [], None, None
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        el = round(time.perf_counter() - t0, 2)
        off = kafka_offset()
        timeline.append({"t_s": el, "kafka_offset": off})
        if off is not None and off > start and first_at is None:
            first_at = el
        if off is not None and off - start >= n:
            done_at = el
            break
        time.sleep(2)
    return {
        "rows_inserted": n,
        "mssql_insert_wall_s": round(insert_s, 2),
        "first_kafka_event_s": first_at,
        "kafka_complete_s": done_at,
        "events_per_s": round(n / done_at, 1) if done_at else None,
        "kafka_offset_start": start,
        "kafka_offset_end": kafka_offset(),
        "timeline": timeline[::3],
        "settings": "Debezium 2.7.3 defaults (batch 2000, poll 500ms); MSSQL CDC capture 5s; Kafka 1 partition",
    }


def bulk_insert():
    client = ch_client()
    client.query("DROP TABLE IF EXISTS benchcmp.insert_bench")
    client.query("CREATE TABLE benchcmp.insert_bench (lo_orderkey UInt64, lo_custkey UInt32, lo_prodkey UInt32, "
                 "lo_year UInt16, lo_quantity UInt16, lo_price Float64, lo_discount UInt8) "
                 "ENGINE=MergeTree ORDER BY lo_orderkey")
    t0 = time.perf_counter()
    client.query("INSERT INTO benchcmp.insert_bench SELECT * FROM benchcmp.lineorder")
    elapsed = time.perf_counter() - t0
    cnt = client.query("SELECT count() FROM benchcmp.insert_bench").result_rows[0][0]
    return {"rows": cnt, "elapsed_s": round(elapsed, 2), "rows_per_s": round(cnt / elapsed, 0)}


# ---------------------------------------------------------------------------
# 6/7. concurrent load + infrastructure sampling
# ---------------------------------------------------------------------------
K6_SCRIPT = '''import http from 'k6/http';
import { check } from 'k6';
import { b64encode } from 'k6/encoding';
const USER = __ENV.CH_USER, PASS = __ENV.CH_PASS, HOST = __ENV.CH_HOST;
const QUERY = 'SELECT lo_year, count() AS orders, round(avg(lo_price),2) AS avg_price, '
  + 'sum(lo_quantity*lo_price) AS gross FROM benchcmp.lineorder '
  + 'WHERE lo_quantity BETWEEN 5 AND 45 GROUP BY lo_year ORDER BY lo_year';
export const options = {
  scenarios: { load: { executor: 'ramping-vus', startVUs: 0, stages: [
    { duration: '20s', target: 10 }, { duration: '20s', target: 50 },
    { duration: '20s', target: 100 }, { duration: '10s', target: 0 }] } },
  thresholds: { http_req_failed: ['rate<0.05'] },
};
const auth = `Basic ${b64encode(USER + ':' + PASS)}`;
export default function () {
  const res = http.post(`http://${HOST}/`, QUERY, { headers: {
    'Authorization': auth, 'Content-Type': 'text/plain; charset=utf-8',
    'X-ClickHouse-Format': 'JSONCompact' }, timeout: '10s' });
  check(res, { 'status 200': (r) => r.status === 200, 'non-empty': (r) => r.body.length > 10 });
}
'''


class InfraMonitor(threading.Thread):
    def __init__(self, containers):
        super().__init__(daemon=True)
        self.containers = containers
        self.samples = []
        self.cpu = []
        self.stop_flag = threading.Event()

    def run(self):
        prev = cpu_ticks()
        while not self.stop_flag.is_set():
            time.sleep(3)
            now_ticks = cpu_ticks()
            total = sum(now_ticks) - sum(prev)
            idle = now_ticks[3] - prev[3]
            if total > 0:
                self.cpu.append(round(100 * (1 - idle / total), 1))
            prev = now_ticks
            rc, out, _ = sh(["docker", "stats", "--no-stream", "--format",
                             "{{.Name}}|{{.CPUPerc}}|{{.MemPerc}}"], timeout=20)
            if rc == 0:
                current = {}
                for line in out.splitlines():
                    parts = line.split("|")
                    if len(parts) == 3:
                        current[parts[0].lstrip("/")] = (float(parts[1].rstrip("%") or 0),
                                                         float(parts[2].rstrip("%") or 0))
                self.samples.append(current)

    def stop(self):
        self.stop_flag.set()


def cpu_ticks():
    first = pathlib.Path("/proc/stat").read_text().splitlines()[0].split()[1:5]
    return [int(x) for x in first]


def concurrent_load():
    script = pathlib.Path("/tmp/opencode/bench_load.js")
    script.write_text(K6_SCRIPT)
    summary = pathlib.Path("/tmp/opencode/bench_k6_summary.json")
    if summary.exists():
        summary.unlink()
    monitor = InfraMonitor([
        "lakehouse-clickhouse", "lakehouse-kafka", "lakehouse-debezium", "lakehouse-ceph-osd",
        "lakehouse-ceph-rgw", "lakehouse-trino", "lakehouse-spark-master", "lakehouse-postgres",
    ])
    monitor.start()
    env = dict(__import__("os").environ)
    env.update({"CH_USER": ev("CLICKHOUSE_USER", "dwh"), "CH_PASS": ev("CLICKHOUSE_PASSWORD"),
                "CH_HOST": "localhost:" + ev("CLICKHOUSE_HTTP_HOST_PORT", "18123")})
    t0 = time.perf_counter()
    cmd = ["k6", "run", "--quiet", "--summary-export", str(summary), str(script)]
    p = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=400)
    wall = time.perf_counter() - t0
    monitor.stop()
    monitor.join(timeout=10)
    infra = {}
    for name in monitor.containers:
        cpu = [s[name][0] for s in monitor.samples if name in s]
        mem = [s[name][1] for s in monitor.samples if name in s]
        if cpu:
            infra[name] = {
                "cpu_avg_pct": round(statistics.mean(cpu), 1),
                "cpu_peak_pct": round(max(cpu), 1),
                "mem_avg_pct": round(statistics.mean(mem), 1),
                "samples": len(cpu),
            }
    k6 = {}
    if summary.exists():
        s = json.loads(summary.read_text())
        metrics = s.get("metrics", {})
        def val(metric, key):
            return metrics.get(metric, {}).get(key)
        k6 = {
            "requests": val("http_reqs", "count"),
            "rps": round(val("http_reqs", "rate") or 0, 2),
            "duration_median_ms": round(val("http_req_duration", "med") or 0, 2),
            "duration_p95_ms": round(val("http_req_duration", "p(95)") or 0, 2),
            "duration_max_ms": round(val("http_req_duration", "max") or 0, 2),
            "error_rate": round(val("http_req_failed", "value") or 0, 5),
            "checks_failed": val("checks", "fails"),
        }
    return {"wall_s": round(wall, 1), "k6": k6, "infrastructure": infra,
            "host_cpu_avg_pct": round(statistics.mean(monitor.cpu), 1) if monitor.cpu else None,
            "host_cpu_peak_pct": round(max(monitor.cpu), 1) if monitor.cpu else None,
            "k6_exit": p.returncode, "k6_stderr": p.stderr[-300:]}


# ---------------------------------------------------------------------------
# 8. storage throughput
# ---------------------------------------------------------------------------
def storage_throughput():
    blob = pathlib.Path("/tmp/opencode/benchdata/blob8m.bin")
    if not blob.exists():
        blob.write_bytes(b"lakehouse" * (8 * 1024 * 1024 // 9))
    common = ("docker run --rm --entrypoint sh -v %s:/data --network lakehouse "
              "-e AWS_ACCESS_KEY_ID=%s -e AWS_SECRET_ACCESS_KEY=%s -e AWS_DEFAULT_REGION=us-east-1 "
              "-e AWS_REQUEST_CHECKSUM_CALCULATION=when_required -e AWS_RESPONSE_CHECKSUM_VALIDATION=when_required "
              "amazon/aws-cli -c " % (shlex.quote(str(DATA)), shlex.quote(ev("CEPH_ACCESS_KEY_ID")),
                                      shlex.quote(ev("CEPH_SECRET_ACCESS_KEY"))))
    put_script = "aws --endpoint-url http://ceph-rgw:8080 s3 cp /data/blob8m.bin s3://%s/bench/blob8m.bin" % ev("S3_BUCKET_LANDING")
    get_script = "aws --endpoint-url http://ceph-rgw:8080 s3 cp s3://%s/bench/blob8m.bin /dev/null" % ev("S3_BUCKET_LANDING")
    out = {}
    for op, script in (("put", put_script), ("get", get_script)):
        t0 = time.perf_counter()
        rc, stdout, stderr = sh(common + shlex.quote(script), timeout=180, shell=True)
        el = time.perf_counter() - t0
        out[op] = {"seconds": round(el, 2), "MiB_per_s": round(8 / el, 2), "ok": rc == 0}
    return {"object_mib": 8, **out}


# ---------------------------------------------------------------------------
# 9. resilience
# ---------------------------------------------------------------------------
def resilience():
    script = ROOT / "benchmarks" / "phase3_failover.py"
    p = subprocess.run([sys.executable, str(script)], capture_output=True, text=True, timeout=500)
    results_path = ROOT / "benchmarks" / "benchmark_results.json"
    data = json.loads(results_path.read_text())
    res = data.get("phase3_failover", {})
    res["runner_exit"] = p.returncode
    return res


def main():
    phase("dataset_generation", gen_dataset)
    phase("load_clickhouse", load_clickhouse)
    phase("load_iceberg", load_iceberg)
    phase("load_starrocks", load_starrocks)
    phase("query_latency", run_queries)
    phase("cdc_ingest", cdc_ingest)
    phase("bulk_insert", bulk_insert)
    phase("concurrent_load", concurrent_load)
    phase("storage_throughput", storage_throughput)
    phase("resilience", resilience)
    OUT.write_text(json.dumps(R, indent=2) + "\n")
    print("\nSaved -> %s" % OUT)
    print(json.dumps({"phases": {k: ("error" if "error" in v else "ok") for k, v in R["phases"].items()}}, indent=2))
    return 0 if all("error" not in v for v in R["phases"].values()) else 1


if __name__ == "__main__":
    sys.exit(main())
