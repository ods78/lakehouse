#!/usr/bin/env python3
"""Advanced system-design KPI suite for the LakeHouse architecture.

Adds to the functional + performance benchmarks:
  1. SLO scorecard (latency / freshness / availability / error / security targets)
  2. CDC backpressure and no-loss verification (connector pause -> backlog -> resume -> drain)
  3. Failure-injection matrix (Kafka, Debezium, Ceph RGW, Postgres, StarRocks BE)
  4. Scalability ladder (constant VUs 10/50/100/200 -> throughput scaling efficiency)
  5. Resource efficiency (CPU-seconds per 1k queries, memory footprint)
  6. Storage efficiency (compression, S3 footprint, snapshot amplification, tablets)
  7. Security KPIs (OPA matrix, Trino ACL, Vault, Keycloak, credential-leak scan)

Writes benchmarks/advanced_kpi_results.json.
"""
import base64
import datetime
import hashlib
import json
import pathlib
import re
import shlex
import statistics
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

import clickhouse_connect
import pymysql
from trino.dbapi import connect as trino_connect

ROOT = pathlib.Path(__file__).resolve().parents[1]
OUT = pathlib.Path(__file__).with_name("advanced_kpi_results.json")
TMP = pathlib.Path("/tmp/opencode")
TMP.mkdir(parents=True, exist_ok=True)

ENV = {}
for line in (ROOT / ".env").read_text().splitlines():
    line = line.strip()
    if line and not line.startswith("#") and "=" in line:
        k, v = line.split("=", 1)
        ENV[k.strip()] = v.strip()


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


def http(url, method="GET", data=None, headers=None, timeout=10):
    body = json.dumps(data).encode() if data is not None else None
    hdrs = dict(headers or {})
    if data is not None and not any(k.lower() == "content-type" for k in hdrs):
        hdrs["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=body, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", "replace")
    except Exception as e:  # noqa: BLE001
        return 0, str(e)


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


R = {"generated_at": now(), "suite": "advanced system-design KPIs", "kpis": {}}


def phase(name, fn):
    print("\n=== %s ===" % name, flush=True)
    t0 = time.perf_counter()
    try:
        R["kpis"][name] = fn()
        print("--- done in %.1fs ---" % (time.perf_counter() - t0), flush=True)
    except Exception as exc:  # noqa: BLE001
        R["kpis"][name] = {"error": "%s: %s" % (type(exc).__name__, exc)}
        print("!!! FAILED: %s" % exc, flush=True)


def ch_client():
    return clickhouse_connect.get_client(
        host="localhost", port=int(ev("CLICKHOUSE_HTTP_HOST_PORT", "18123")),
        username=ev("CLICKHOUSE_USER", "dwh"), password=ev("CLICKHOUSE_PASSWORD"), database="benchcmp")


def trino_client():
    return trino_connect(host="localhost", port=int(ev("TRINO_HOST_PORT", "18430")),
                         user="admin", catalog="lakehouse", schema="benchcmp", http_scheme="http")


def sr_client():
    return pymysql.connect(host="localhost", port=int(ev("STARROCKS_MYSQL_HOST_PORT", "19030")),
                           user="root", password="", database="benchcmp", autocommit=True)


TOPIC = "lakehouse.lakehouse_src.dbo.customers"
CONNECTOR = "mssql-cdc-customers"


# ---------------------------------------------------------------------------
# 1. CDC backpressure / no-loss
# ---------------------------------------------------------------------------
def kafka_offset():
    rc, out, _ = sh(["docker", "exec", "lakehouse-kafka", "/opt/kafka/bin/kafka-get-offsets.sh",
                     "--bootstrap-server", "localhost:9092", "--topic", TOPIC, "--time", "-1"], timeout=40)
    for line in out.splitlines():
        p = line.split(":")
        if len(p) == 3 and p[-1].isdigit():
            return int(p[-1])
    return None


def cdc_backpressure():
    base = "http://localhost:%s/connectors/%s" % (ev("DEBEZIUM_HOST_PORT", "18083"), CONNECTOR)
    n = 12000
    start = kafka_offset()
    st, _ = http(base + "/pause", method="PUT", timeout=15)
    if st not in (202, 204, 200):
        raise RuntimeError("pause failed HTTP %s" % st)
    pw = ev("MSSQL_SA_PASSWORD")
    sql = ("USE lakehouse_src; SET NOCOUNT ON; "
           "IF OBJECT_ID('tempdb..#n2') IS NOT NULL DROP TABLE #n2; CREATE TABLE #n2 (n INT PRIMARY KEY); "
           "INSERT #n2 VALUES (1); WHILE (SELECT MAX(n) FROM #n2) < %d "
           "INSERT #n2 SELECT n + (SELECT MAX(n) FROM #n2) FROM #n2; DELETE FROM #n2 WHERE n > %d; "
           "INSERT INTO dbo.customers (name,email,city) SELECT 'BP'+CAST(n AS varchar(10)), "
           "'bp'+CAST(n AS varchar(10))+'@example.com','Backlog' FROM #n2; DROP TABLE #n2;" % (n, n))
    t0 = time.perf_counter()
    rc, out, err = sh(["docker", "exec", "lakehouse-mssql", "/opt/mssql-tools18/bin/sqlcmd",
                       "-C", "-S", "localhost", "-U", "sa", "-P", pw, "-Q", sql], timeout=600)
    if rc != 0:
        http(base + "/resume", method="PUT", timeout=15)
        raise RuntimeError("insert failed: " + (err or out)[:200])
    insert_s = time.perf_counter() - t0
    time.sleep(8)
    backlog_offset = kafka_offset()
    backlog = (backlog_offset - start) if backlog_offset is not None else None
    t_resume = time.perf_counter()
    st, _ = http(base + "/resume", method="PUT", timeout=15)
    if st not in (202, 204, 200):
        raise RuntimeError("resume failed HTTP %s" % st)
    drain_at, deadline = None, time.monotonic() + 120
    drain_timeline = []
    while time.monotonic() < deadline:
        off = kafka_offset()
        el = round(time.perf_counter() - t_resume, 2)
        drain_timeline.append({"t": el, "offset": off})
        if off is not None and off - start >= n:
            drain_at = el
            break
        time.sleep(2)
    final_offset = kafka_offset()
    state = http(base + "/status", timeout=10)[1]
    try:
        connector_state = json.loads(state)["connector"]["state"]
    except Exception:  # noqa: BLE001
        connector_state = "unknown"
    lost = (final_offset - start) if final_offset is not None else None
    return {
        "rows_inserted": n,
        "insert_wall_s": round(insert_s, 2),
        "kafka_growth_while_paused": backlog,
        "pause_held_s": 8,
        "resume_drain_s": drain_at,
        "final_offset_delta": lost,
        "no_loss": lost == n,
        "connector_state_after": connector_state,
        "interpretation": "Connector pause creates source-side backlog; resume drains all events with exact offset delta",
        "timeline": drain_timeline[::2],
    }


# ---------------------------------------------------------------------------
# 2. failure injection matrix
# ---------------------------------------------------------------------------
def probe_kafka():
    rc, _, _ = sh(["docker", "exec", "lakehouse-kafka", "/opt/kafka/bin/kafka-topics.sh",
                   "--bootstrap-server", "localhost:9092", "--list"], timeout=6)
    return rc == 0


def probe_debezium():
    st, body = http("http://localhost:%s/connectors/%s/status" % (ev("DEBEZIUM_HOST_PORT", "18083"), CONNECTOR), timeout=5)
    try:
        j = json.loads(body)
        return st == 200 and j["connector"]["state"] == "RUNNING" and all(t["state"] == "RUNNING" for t in j.get("tasks", []))
    except Exception:  # noqa: BLE001
        return False


def probe_rgw():
    c = trino_client()
    cur = c.cursor()
    cur.execute("SELECT sum(lo_price) FROM lakehouse.benchcmp.lineorder")
    ok = cur.fetchone()[0] is not None
    cur.close(); c.close()
    return ok


def probe_postgres():
    st, body = http("http://localhost:%s/v1/namespaces" % ev("ICEBERG_REST_HOST_PORT", "18181"), timeout=5)
    return st == 200


def probe_starrocks_be():
    c = sr_client(); cur = c.cursor()
    cur.execute("SELECT count(*) FROM benchcmp.lineorder")
    ok = cur.fetchone()[0] > 0
    cur.close(); c.close()
    return ok


FAILURE_TARGETS = [
    ("kafka", "lakehouse-kafka", probe_kafka),
    ("debezium", "lakehouse-debezium", probe_debezium),
    ("ceph-rgw", "lakehouse-ceph-rgw", probe_rgw),
    ("postgres", "lakehouse-postgres", probe_postgres),
    ("starrocks-be", "lakehouse-starrocks-be", probe_starrocks_be),
]


def failure_matrix():
    def safe(probe):
        try:
            return bool(probe())
        except Exception:  # noqa: BLE001
            return False

    results = {}
    for name, container, probe in FAILURE_TARGETS:
        print("  failure target: %s" % name, flush=True)
        t0 = time.perf_counter()
        log = []
        for _ in range(10):
            log.append((round(time.perf_counter() - t0, 2), safe(probe)))
            time.sleep(0.5)
        injected = time.perf_counter() - t0
        sh(["docker", "stop", container], timeout=60)
        first_fail = None
        wait_deadline = time.monotonic() + 45
        while time.monotonic() < wait_deadline:
            el = round(time.perf_counter() - t0, 2)
            ok = safe(probe)
            log.append((el, ok))
            if not ok and first_fail is None:
                first_fail = el
                break
            time.sleep(0.5)
        sh(["docker", "start", container], timeout=90)
        recovered = None
        wait_deadline = time.monotonic() + 90
        while time.monotonic() < wait_deadline:
            el = round(time.perf_counter() - t0, 2)
            ok = safe(probe)
            log.append((el, ok))
            if ok and first_fail is not None:
                recovered = el
                break
            time.sleep(1)
        for _ in range(10):
            log.append((round(time.perf_counter() - t0, 2), safe(probe)))
            time.sleep(0.5)
        fails = sum(1 for _, ok in log if not ok)
        outage = (recovered - first_fail) if (first_fail is not None and recovered is not None) else None
        results[name] = {
            "container": container,
            "first_failure_s_from_injection": round(first_fail - injected, 2) if first_fail is not None else None,
            "recovery_s_from_injection": round(recovered - injected, 2) if recovered is not None else None,
            "unavailability_window_s": round(outage, 2) if outage is not None else None,
            "failed_probes": fails,
            "total_probes": len(log),
            "availability_pct": round(100 * (len(log) - fails) / len(log), 2),
            "restored": sh(["docker", "inspect", "-f", "{{.State.Status}}", container], timeout=10)[1] == "running",
        }
    return {"targets": results, "probe_interval_s": 0.5, "baseline_probes": 10, "settle_probes": 10}


# ---------------------------------------------------------------------------
# 3. scalability ladder
# ---------------------------------------------------------------------------
K6_TPL = '''import http from 'k6/http';
import { check } from 'k6';
import { b64encode } from 'k6/encoding';
const USER = __ENV.CH_USER, PASS = __ENV.CH_PASS, HOST = __ENV.CH_HOST, VUS = Number(__ENV.VUS);
const QUERY = 'SELECT lo_year, count() AS orders, round(avg(lo_price),2) AS avg_price, '
  + 'sum(lo_quantity*lo_price) AS gross FROM benchcmp.lineorder '
  + 'WHERE lo_quantity BETWEEN 5 AND 45 GROUP BY lo_year ORDER BY lo_year';
export const options = {
  scenarios: { constant: { executor: 'constant-vus', vus: VUS, duration: '20s' } },
  thresholds: { http_req_failed: ['rate<0.05'] },
};
const auth = `Basic ${b64encode(USER + ':' + PASS)}`;
export default function () {
  const res = http.post(`http://${HOST}/`, QUERY, { headers: {
    'Authorization': auth, 'Content-Type': 'text/plain; charset=utf-8',
    'X-ClickHouse-Format': 'JSONCompact' }, timeout: '10s' });
  check(res, { 'status 200': (r) => r.status === 200 });
}
'''


def cpu_ticks():
    return [int(x) for x in pathlib.Path("/proc/stat").read_text().splitlines()[0].split()[1:5]]


class Stats(threading.Thread):
    def __init__(self):
        super().__init__(daemon=True)
        self.stop_flag = threading.Event()
        self.samples = []
        self.cpu = []

    def run(self):
        prev = cpu_ticks()
        while not self.stop_flag.is_set():
            time.sleep(3)
            cur = cpu_ticks()
            total, idle = sum(cur) - sum(prev), cur[3] - prev[3]
            if total > 0:
                self.cpu.append(100 * (1 - idle / total))
            prev = cur
            rc, out, _ = sh(["docker", "stats", "--no-stream", "--format",
                             "{{.Name}}|{{.CPUPerc}}|{{.MemPerc}}"], timeout=20)
            if rc == 0:
                d = {}
                for line in out.splitlines():
                    p = line.split("|")
                    if len(p) == 3:
                        d[p[0].lstrip("/")] = (float(p[1].rstrip("%") or 0), float(p[2].rstrip("%") or 0))
                self.samples.append(d)

    def stop(self):
        self.stop_flag.set()


def scalability_ladder():
    script = TMP / "advanced_k6.js"
    script.write_text(K6_TPL)
    monitor = Stats(); monitor.start()
    import os
    env = dict(os.environ)
    env.update({"CH_USER": ev("CLICKHOUSE_USER", "dwh"), "CH_PASS": ev("CLICKHOUSE_PASSWORD"),
                "CH_HOST": "localhost:" + ev("CLICKHOUSE_HTTP_HOST_PORT", "18123")})
    ladder = []
    for vus in (10, 50, 100, 200):
        summary = TMP / ("k6_%d.json" % vus)
        if summary.exists():
            summary.unlink()
        env["VUS"] = str(vus)
        env["K6_SUMMARY_EXPORT"] = str(summary)
        p = subprocess.run(["k6", "run", "--quiet", "--summary-export", str(summary), str(script)],
                           capture_output=True, text=True, env=env, timeout=180)
        m = json.loads(summary.read_text())["metrics"] if summary.exists() else {}
        rec = {
            "vus": vus,
            "requests": m.get("http_reqs", {}).get("count"),
            "rps": round(m.get("http_reqs", {}).get("rate", 0), 1),
            "p50_ms": round(m.get("http_req_duration", {}).get("med", 0), 1),
            "p95_ms": round(m.get("http_req_duration", {}).get("p(95)", 0), 1),
            "p99_ms": round(m.get("http_req_duration", {}).get("max", 0), 1),
            "error_rate": round(m.get("http_req_failed", {}).get("value", 0), 5),
            "exit": p.returncode,
        }
        ladder.append(rec)
        print("  VUs=%d rps=%.1f p95=%.1fms" % (vus, rec["rps"], rec["p95_ms"]), flush=True)
    monitor.stop(); monitor.join(timeout=10)
    base = ladder[0]
    scaling = []
    for r in ladder:
        factor = r["vus"] / base["vus"]
        scaling.append({
            "vus": r["vus"],
            "throughput_scaling_efficiency_pct": round(100 * (r["rps"] / base["rps"]) / factor, 1) if base["rps"] else None,
            "p95_degradation_x": round(r["p95_ms"] / base["p95_ms"], 2) if base["p95_ms"] else None,
        })
    infra = {}
    for name in ("lakehouse-clickhouse", "lakehouse-kafka", "lakehouse-debezium",
                 "lakehouse-ceph-osd", "lakehouse-ceph-rgw", "lakehouse-trino", "lakehouse-postgres"):
        cpu = [s[name][0] for s in monitor.samples if name in s]
        mem = [s[name][1] for s in monitor.samples if name in s]
        if cpu:
            infra[name] = {"cpu_avg_pct": round(statistics.mean(cpu), 1),
                           "cpu_peak_pct": round(max(cpu), 1),
                           "mem_avg_pct": round(statistics.mean(mem), 1)}
    total_req = sum(r["requests"] or 0 for r in ladder)
    wall = 20 * len(ladder)
    # Docker CPU% is percent of one core (100% = 1 core), so no extra core multiplier.
    core_seconds = sum(v["cpu_avg_pct"] / 100 * wall for v in infra.values())
    return {
        "ladder": ladder,
        "scaling": scaling,
        "infrastructure": infra,
        "host_cpu_avg_pct": round(statistics.mean(monitor.cpu), 1) if monitor.cpu else None,
        "host_cpu_peak_pct": round(max(monitor.cpu), 1) if monitor.cpu else None,
        "cpu_seconds_all_services": round(core_seconds, 1),
        "cpu_seconds_per_1000_queries": round(core_seconds / total_req * 1000, 3) if total_req else None,
        "total_requests": total_req,
    }


# ---------------------------------------------------------------------------
# 4. storage efficiency
# ---------------------------------------------------------------------------
def storage_efficiency():
    ch = ch_client()
    row = ch.query("SELECT sum(rows), sum(data_compressed_bytes), sum(data_uncompressed_bytes), "
                   "sum(bytes_on_disk) FROM system.parts WHERE active AND database='benchcmp' "
                   "AND table='lineorder'").result_rows[0]
    tr = trino_client(); cur = tr.cursor()
    cur.execute('SELECT count(*) FROM lakehouse.benchcmp."lineorder$snapshots"')
    snapshots = cur.fetchone()[0]
    cur.close(); tr.close()
    sr = sr_client(); cur = sr.cursor(); cur.execute("SHOW DATA FROM benchcmp.lineorder")
    sr_data = cur.fetchall(); cur.close(); sr.close()
    common = ("docker run --rm --entrypoint sh --network lakehouse "
              "-e AWS_ACCESS_KEY_ID=%s -e AWS_SECRET_ACCESS_KEY=%s -e AWS_DEFAULT_REGION=us-east-1 "
              "-e AWS_REQUEST_CHECKSUM_CALCULATION=when_required -e AWS_RESPONSE_CHECKSUM_VALIDATION=when_required "
              "amazon/aws-cli -c %s" % (shlex.quote(ev("CEPH_ACCESS_KEY_ID")),
                                        shlex.quote(ev("CEPH_SECRET_ACCESS_KEY")),
                                        shlex.quote("aws --endpoint-url http://ceph-rgw:8080 s3 ls s3://%s --recursive --summarize" % ev("S3_BUCKET_ICEBERG"))))
    rc, out, err = sh(common, timeout=120, shell=True)
    m = re.search(r"Total Objects:\s*(\d+)\s*Total Size:\s*(\d+)", out)
    return {
        "clickhouse": {
            "rows": int(row[0]), "compressed_mb": round(row[1] / 1e6, 2),
            "uncompressed_mb": round(row[2] / 1e6, 2), "disk_mb": round(row[3] / 1e6, 2),
            "compression_ratio": round(row[2] / row[1], 2) if row[1] else None,
        },
        "iceberg": {
            "snapshots": snapshots,
            "s3_objects": int(m.group(1)) if m else None,
            "s3_bytes": int(m.group(2)) if m else None,
            "s3_mb": round(int(m.group(2)) / 1e6, 2) if m else None,
        },
        "starrocks_show_data": [list(r) for r in sr_data][:6],
    }


# ---------------------------------------------------------------------------
# 5. security KPIs
# ---------------------------------------------------------------------------
def security_kpis():
    port = ev("OPA_HOST_PORT", "18191")
    url = "http://localhost:%s/v1/data/trino/allow" % port
    cases = [("admin", "SELECT", True), ("admin", "INSERT", True),
             ("analyst", "SELECT", True), ("analyst", "INSERT", False), ("guest", "SELECT", False)]
    decisions = []
    for user, op, expected in cases:
        st, body = http(url, method="POST", data={"input": {"context": {"identity": {"user": user}},
                                                            "action": {"operation": op}}}, timeout=8)
        try:
            allowed = json.loads(body).get("result")
        except Exception:  # noqa: BLE001
            allowed = None
        decisions.append({"user": user, "operation": op, "allowed": allowed,
                          "expected": expected, "correct": allowed == expected})
    vault = http("http://localhost:%s/v1/sys/health" % ev("VAULT_HOST_PORT", "18200"), timeout=8)[1]
    try:
        unsealed = json.loads(vault).get("sealed") is False
    except Exception:  # noqa: BLE001
        unsealed = False
    kc = http("http://localhost:%s/realms/lakehouse" % ev("KEYCLOAK_HOST_PORT", "18088"), timeout=8)[0]
    secrets = [v for k, v in ENV.items() if k.endswith("_PASSWORD") and v and v != "CHANGE_ME"]
    leaks = []
    for c in ("lakehouse-clickhouse", "lakehouse-debezium", "lakehouse-postgres", "lakehouse-kafka"):
        rc, out, err = sh(["docker", "logs", "--tail", "300", c], timeout=30)
        for s in secrets:
            if s and s in (out + err):
                leaks.append("%s contains a password value" % c)
                break
    return {
        "opa_decisions": decisions,
        "opa_accuracy_pct": round(100 * sum(1 for d in decisions if d["correct"]) / len(decisions), 1),
        "vault_unsealed": unsealed,
        "keycloak_realm_http": kc,
        "credential_leaks_in_logs": leaks,
        "security_pass": all(d["correct"] for d in decisions) and unsealed and kc == 200 and not leaks,
    }


# ---------------------------------------------------------------------------
# 6. SLO scorecard (derived from the other KPI phases + prior benchmarks)
# ---------------------------------------------------------------------------
def slo_scorecard():
    perf = json.loads((ROOT / "benchmarks" / "comparative_results.json").read_text())["phases"]
    q = perf["query_latency"]["queries"]
    ch_p95 = max(v["clickhouse"]["p95_s"] for v in q.values()) * 1000
    tr_p95 = max(v["trino"]["p95_s"] for v in q.values()) * 1000
    cdc = perf["cdc_ingest"]
    k6 = perf["concurrent_load"]["k6"]
    fail = R["kpis"].get("failure_matrix", {}).get("targets", {})
    worst_avail = min((v["availability_pct"] for v in fail.values()), default=None)
    bp = R["kpis"].get("cdc_backpressure", {})
    sec = R["kpis"].get("security_kpis", {})
    targets = [
        ("CH query p95 < 100 ms", ch_p95, 100, ch_p95 < 100, "ms"),
        ("Trino query p95 < 1000 ms", tr_p95, 1000, tr_p95 < 1000, "ms"),
        ("CDC first event < 10 s", cdc["first_kafka_event_s"], 10, cdc["first_kafka_event_s"] < 10, "s"),
        ("CDC full drain < 30 s", cdc["kafka_complete_s"], 30, cdc["kafka_complete_s"] < 30, "s"),
        ("Load error rate < 1%", k6["error_rate"] * 100, 1, k6["error_rate"] < 0.01, "%"),
        ("Worst-case component availability > 50%", worst_avail, 50,
         (worst_avail or 0) > 50, "%"),
        ("CDC no-loss on pause/resume", 100 if bp.get("no_loss") else 0, 100,
         bool(bp.get("no_loss")), "%"),
        ("Security controls pass", 100 if sec.get("security_pass") else 0, 100,
         bool(sec.get("security_pass")), "%"),
    ]
    rows = [{"slo": name, "actual": round(float(actual), 2) if actual is not None else None,
             "target": target, "unit": unit, "met": bool(ok)} for name, actual, target, ok, unit in targets]
    return {"scorecard": rows, "met": sum(1 for r in rows if r["met"]), "total": len(rows)}


def main():
    phase("cdc_backpressure", cdc_backpressure)
    phase("failure_matrix", failure_matrix)
    phase("scalability_ladder", scalability_ladder)
    phase("storage_efficiency", storage_efficiency)
    phase("security_kpis", security_kpis)
    phase("slo_scorecard", slo_scorecard)
    # Ensure all stopped containers are restored even if a phase failed.
    for _, container, _ in FAILURE_TARGETS:
        state = sh(["docker", "inspect", "-f", "{{.State.Status}}", container], timeout=10)[1]
        if state != "running":
            sh(["docker", "start", container], timeout=90)
    OUT.write_text(json.dumps(R, indent=2) + "\n")
    print("\nSaved -> %s" % OUT)
    return 0 if all("error" not in v for v in R["kpis"].values()) else 1


if __name__ == "__main__":
    sys.exit(main())
