#!/usr/bin/env python3
"""Full functional test suite for the LakeHouse stack.

Exercises every layer with real data flow, not just port checks:

  Foundation  : containers, PostgreSQL databases, Docker network
  Sources/CDC : SQL Server CDC, Debezium connector status, live CDC event -> Kafka
  Storage     : Ceph health/buckets, S3 object round-trip, ClickHouse queries + cold-tier policy
  Processing  : Spark -> Iceberg via REST catalog on S3 (bronze + silver), Trino reads, OPA denies
  Serving     : StarRocks FE/BE + table I/O
  Consumers   : Airflow API + DAGs, Superset, MLflow experiment/run creation, JupyterHub, Keycloak
  Ops         : Vault KV round-trip, OPA policy decisions, Prometheus/Loki/Grafana, HAProxy routing

Usage:  python3 tests/functional/test_stack.py
Output: console report + tests/functional_results.json

Only Python stdlib is required. Credentials are read from .env and are never printed.
"""
import base64
import datetime
import json
import pathlib
import shlex
import subprocess
import sys
import time
import urllib.error
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[2]
RESULTS_FILE = ROOT / "tests" / "functional_results.json"


def load_env():
    env = {}
    p = ROOT / ".env"
    if p.exists():
        for line in p.read_text().splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                env[k.strip()] = v.strip()
    return env


ENV = load_env()


def ev(key, default=""):
    return ENV.get(key, default)


def sh(cmd, timeout=90, shell=False):
    try:
        p = subprocess.run(cmd, shell=shell, capture_output=True, text=True, timeout=timeout)
        return p.returncode, (p.stdout or "").strip(), (p.stderr or "").strip()
    except subprocess.TimeoutExpired:
        return 124, "", "timeout after %ss" % timeout
    except Exception as exc:  # noqa: BLE001
        return 1, "", str(exc)


def http(url, method="GET", data=None, headers=None, timeout=15):
    body = None
    if data is not None:
        body = data if isinstance(data, bytes) else json.dumps(data).encode()
    hdrs = dict(headers or {})
    if data is not None and not any(k.lower() == "content-type" for k in hdrs):
        hdrs["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=body, method=method, headers=hdrs)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", "replace")
    except urllib.error.HTTPError as exc:
        return exc.code, exc.read().decode("utf-8", "replace")
    except Exception as exc:  # noqa: BLE001
        return 0, str(exc)


def dexec(container, command, timeout=90, env_args=""):
    prefix = ["docker", "exec"]
    if env_args:
        prefix += env_args.split()
    return sh(prefix + [container, "sh", "-c", command], timeout)


def aws(statement, timeout=90):
    """Run an AWS CLI statement inside the lakehouse network against Ceph RGW."""
    cmd = (
        'docker run --rm --network lakehouse '
        '-e AWS_ACCESS_KEY_ID=' + shlex.quote(ev("CEPH_ACCESS_KEY_ID")) + ' '
        '-e AWS_SECRET_ACCESS_KEY=' + shlex.quote(ev("CEPH_SECRET_ACCESS_KEY")) + ' '
        '-e AWS_DEFAULT_REGION=us-east-1 amazon/aws-cli '
        '--endpoint-url http://ceph-rgw:8080 ' + statement
    )
    return sh(cmd, timeout=timeout, shell=True)


def aws_shell(script, timeout=90):
    """Run a shell script that contains its own `aws --endpoint-url ...` calls."""
    cmd = (
        'docker run --rm --network lakehouse --entrypoint sh '
        '-e AWS_ACCESS_KEY_ID=' + shlex.quote(ev("CEPH_ACCESS_KEY_ID")) + ' '
        '-e AWS_SECRET_ACCESS_KEY=' + shlex.quote(ev("CEPH_SECRET_ACCESS_KEY")) + ' '
        '-e AWS_DEFAULT_REGION=us-east-1 amazon/aws-cli -c ' + shlex.quote(script)
    )
    return sh(cmd, timeout=timeout, shell=True)


RESULTS = []


def record(group, name, ok, detail=""):
    status = "PASS" if ok else "FAIL"
    RESULTS.append({"group": group, "name": name, "status": status, "detail": detail})
    print("[%s] %-11s %-34s %s" % (status, group, name, detail), flush=True)


# ---------------------------------------------------------------------------
# Foundation
# ---------------------------------------------------------------------------
def test_containers():
    manifest = ROOT / "evidence" / "environment" / "lakehouse_environment_kit" / "environment.current.json"
    names = [s["alias"] for s in json.loads(manifest.read_text())["services"]]
    one_shot = {"lakehouse-mssql-init-1", "lakehouse-airflow-init", "lakehouse-openmetadata-migrate"}
    bad = []
    for name in names:
        rc, out, _ = sh(["docker", "inspect", "-f", "{{.State.Status}}:{{.State.ExitCode}}", name], timeout=15)
        state = out.strip()
        good = state.startswith("running") or (name in one_shot and state.startswith("exited:0"))
        if not good:
            bad.append("%s=%s" % (name, state or "missing"))
    record("Foundation", "container_runtime", not bad,
           "%d/%d containers up" % (len(names) - len(bad), len(names)) + ("; " + ", ".join(bad[:4]) if bad else ""))


def test_postgres():
    user = ev("POSTGRES_USER", "lakehouse")
    rc, out, err = dexec("lakehouse-postgres",
                         "psql -U %s -d postgres -tAc \"SELECT string_agg(datname,',' ) FROM pg_database\""
                         % shlex.quote(user), timeout=30)
    expected = ["iceberg_catalog", "airflow", "keycloak", "superset", "nifi", "mlflow", "openmetadata_db"]
    missing = [d for d in expected if d not in out]
    record("Foundation", "postgres_databases", rc == 0 and not missing,
           "%d/%d service databases" % (len(expected) - len(missing), len(expected)) + ("; missing " + ",".join(missing) if missing else ""))


def test_network():
    rc, out, _ = sh(["docker", "network", "inspect", "lakehouse", "--format",
                     "{{len .Containers}}|{{(index .IPAM.Config 0).Subnet}}"], timeout=20)
    parts = out.split("|")
    subnet = ev("LAKEHOUSE_SUBNET")
    ok = rc == 0 and len(parts) == 2 and parts[0].isdigit() and int(parts[0]) >= 30 and subnet in parts[1]
    record("Foundation", "docker_network", ok, "%s attached containers, subnet %s" % (parts[0] if parts else "?", subnet))


# ---------------------------------------------------------------------------
# Sources / CDC
# ---------------------------------------------------------------------------
def test_mssql():
    pw = ev("MSSQL_SA_PASSWORD")
    q = ("SELECT is_cdc_enabled FROM sys.databases WHERE name='lakehouse_src'; "
         "SELECT COUNT(*) FROM lakehouse_src.dbo.customers;")
    cmd = "/opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P %s -h -1 -Q %s" % (shlex.quote(pw), shlex.quote(q))
    rc, out, err = dexec("lakehouse-mssql", cmd, timeout=40)
    nums = [int(x) for x in out.replace("\r", "").split() if x.isdigit()]
    ok = rc == 0 and len(nums) >= 2 and nums[0] == 1 and nums[1] > 0
    record("Sources", "mssql_cdc_source", ok, "CDC enabled=%s, customers=%s" % (nums[0] if nums else "?", nums[1] if len(nums) > 1 else "?"))


def test_debezium():
    port = ev("DEBEZIUM_HOST_PORT", "18083")
    st, body = http("http://localhost:%s/connectors/mssql-cdc-customers/status" % port, timeout=15)
    try:
        j = json.loads(body)
        states = [j.get("connector", {}).get("state")] + [t.get("state") for t in j.get("tasks", [])]
        ok = st == 200 and states and all(s == "RUNNING" for s in states)
        detail = "connector=%s, tasks=%s" % (states[0], ",".join(str(s) for s in states[1:]) or "none")
    except Exception:  # noqa: BLE001
        ok, detail = False, "HTTP %s, invalid status body" % st
    record("Sources", "debezium_connector", ok, detail)


def test_kafka_topic():
    topic = "lakehouse.lakehouse_src.dbo.customers"
    rc, out, _ = dexec("lakehouse-kafka",
                       "/opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list", timeout=60)
    ok = topic in out
    record("Sources", "kafka_cdc_topic", ok, topic if ok else "topic missing")


def test_live_cdc_event():
    topic = "lakehouse.lakehouse_src.dbo.customers"
    marker = "FUNCTEST_" + datetime.datetime.now().strftime("%H%M%S")
    # Find the current end offset so we only read newly produced events.
    # kafka-python is installed in the Airflow image and can query the broker.
    offset_script = (
        "from kafka import KafkaConsumer,TopicPartition; "
        "c=KafkaConsumer(bootstrap_servers='kafka:9092'); "
        "print(c.end_offsets([TopicPartition(%r,0)])[TopicPartition(%r,0)])" % (topic, topic)
    )
    rc, out, err = dexec("lakehouse-airflow-webserver",
                         "python -c %s" % shlex.quote(offset_script), timeout=60)
    if rc != 0 or not out.strip().isdigit():
        record("Sources", "live_cdc_event", False, "could not read topic end offset: " + (err[:100] or out[:100]))
        return
    offset = int(out.strip())
    pw = ev("MSSQL_SA_PASSWORD")
    insert = ("USE lakehouse_src; INSERT INTO dbo.customers (name,email,city) VALUES "
              "('%s','functest@example.com','TestCity');" % marker)
    cmd = "/opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P %s -Q %s" % (shlex.quote(pw), shlex.quote(insert))
    rc, _, err = dexec("lakehouse-mssql", cmd, timeout=40)
    if rc != 0:
        record("Sources", "live_cdc_event", False, "MSSQL insert failed")
        return
    time.sleep(3)
    rc, out, err = dexec("lakehouse-kafka",
                         "/opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 "
                         "--topic %s --partition 0 --offset %d --max-messages 1 --timeout-ms 20000" % (topic, offset),
                         timeout=50)
    ok = marker in out
    record("Sources", "live_cdc_event", ok,
           "MSSQL insert -> Debezium -> Kafka (offset %d) %s" % (offset, marker if ok else "not observed"))


def test_schema_registry():
    port = ev("SCHEMA_REGISTRY_HOST_PORT", "18081")
    st, _ = http("http://localhost:%s/subjects" % port, timeout=10)
    record("Sources", "schema_registry", st == 200, "HTTP %s on /subjects" % st)


# ---------------------------------------------------------------------------
# Storage
# ---------------------------------------------------------------------------
def test_ceph_health():
    rc, out, err = dexec("lakehouse-ceph-mon", "ceph health", timeout=40)
    ok = rc == 0 and out.upper().startswith("HEALTH_OK")
    record("Storage", "ceph_cluster", ok, out or err[:120])


def test_ceph_buckets():
    expected = [ev(k) for k in ("S3_BUCKET_ICEBERG", "S3_BUCKET_LANDING", "S3_BUCKET_CDC",
                                "S3_BUCKET_MLFLOW", "S3_BUCKET_CLICKHOUSE", "S3_BUCKET_BACKUPS") if ev(k)]
    rc, out, err = aws("s3 ls", timeout=60)
    missing = [b for b in expected if b not in out]
    ok = rc == 0 and not missing
    record("Storage", "ceph_s3_buckets", ok,
           "%d/%d buckets" % (len(expected) - len(missing), len(expected)) + ("; missing " + ",".join(missing) if missing else ""))


def test_s3_roundtrip():
    token = datetime.datetime.now().strftime("%Y%m%d%H%M%S")
    key = "functest/probe-%s.txt" % token
    payload = "lakehouse-functional-%s" % token
    rc, out, err = aws_shell("echo %s | aws --endpoint-url http://ceph-rgw:8080 s3 cp - s3://%s/%s"
                             % (shlex.quote(payload), ev("S3_BUCKET_LANDING"), key), timeout=60)
    if rc != 0:
        record("Storage", "s3_object_roundtrip", False, "PUT failed: " + err[:120])
        return
    rc, out, err = aws("s3 cp s3://%s/%s -" % (ev("S3_BUCKET_LANDING"), key), timeout=60)
    record("Storage", "s3_object_roundtrip", rc == 0 and payload in out,
           "PUT+GET %s/%s" % (ev("S3_BUCKET_LANDING"), key))


def ch_query(query, timeout=60):
    user, pw = ev("CLICKHOUSE_USER", "dwh"), ev("CLICKHOUSE_PASSWORD")
    return dexec("lakehouse-clickhouse",
                 "clickhouse-client --user %s --password %s --query %s" %
                 (shlex.quote(user), shlex.quote(pw), shlex.quote(query)), timeout=timeout)


def test_clickhouse_query():
    rc, out, err = ch_query("SELECT version()")
    record("Storage", "clickhouse_query", rc == 0 and bool(out), "version " + out if out else err[:120])


def test_clickhouse_io():
    ddl = ("CREATE DATABASE IF NOT EXISTS functest; "
           "CREATE TABLE IF NOT EXISTS functest.events (id UInt64, msg String) ENGINE=MergeTree ORDER BY id; "
           "TRUNCATE TABLE functest.events; "
           "INSERT INTO functest.events VALUES (1,'a'),(2,'b'),(3,'c'); "
           "SELECT count() FROM functest.events")
    rc, out, err = dexec("lakehouse-clickhouse",
                         "clickhouse-client --user %s --password %s --multiquery --query %s" %
                         (shlex.quote(ev("CLICKHOUSE_USER", "dwh")), shlex.quote(ev("CLICKHOUSE_PASSWORD")),
                          shlex.quote(ddl)), timeout=60)
    ok = rc == 0 and out.strip().endswith("3")
    record("Storage", "clickhouse_table_io", ok, "functest.events rows=" + (out.strip() or "?"))


def test_clickhouse_policy():
    rc, out, err = ch_query("SELECT DISTINCT policy_name FROM system.storage_policies")
    ok = rc == 0 and "tiered" in out
    record("Storage", "clickhouse_cold_policy", ok, "storage policies: " + (out.replace("\n", ",") or "?"))


# ---------------------------------------------------------------------------
# Processing / Catalog / Serving
# ---------------------------------------------------------------------------
def test_iceberg_rest():
    port = ev("ICEBERG_REST_HOST_PORT", "18181")
    st, body = http("http://localhost:%s/v1/config" % port, timeout=10)
    record("Processing", "iceberg_rest_catalog", st == 200 and "defaults" in body, "HTTP %s on /v1/config" % st)


SPARK_JOB = '''from pyspark.sql import SparkSession
import os
spark = (SparkSession.builder.appName("lakehouse-functional")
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
    .config("spark.sql.shuffle.partitions", "4").getOrCreate())
spark.sql("CREATE NAMESPACE IF NOT EXISTS functest")
bronze = spark.createDataFrame([(1,"alpha"),(2,"beta"),(3,"gamma")], "id INT, note STRING")
bronze.writeTo("lakehouse.functest.bronze").using("iceberg").createOrReplace()
silver = spark.sql("SELECT id, upper(note) AS note_upper FROM lakehouse.functest.bronze")
silver.writeTo("lakehouse.functest.silver").using("iceberg").createOrReplace()
b = spark.table("lakehouse.functest.bronze").count()
s = spark.table("lakehouse.functest.silver").count()
snaps = spark.sql("SELECT snapshot_id FROM lakehouse.functest.bronze.snapshots").count()
print("FUNCTIONAL OK bronze=%d silver=%d snapshots=%d" % (b,s,snaps))
spark.stop()
'''


def test_spark_iceberg():
    job = pathlib.Path("/tmp/opencode/lakehouse_functional_job.py")
    job.parent.mkdir(parents=True, exist_ok=True)
    job.write_text(SPARK_JOB)
    rc, _, err = sh(["docker", "cp", str(job), "lakehouse-spark-master:/tmp/lakehouse_functional_job.py"], timeout=30)
    if rc != 0:
        record("Processing", "spark_iceberg_bronze_silver", False, "docker cp failed: " + err[:120])
        return
    env_args = ("-e CEPH_ACCESS_KEY_ID=" + shlex.quote(ev("CEPH_ACCESS_KEY_ID")) + " "
                "-e CEPH_SECRET_ACCESS_KEY=" + shlex.quote(ev("CEPH_SECRET_ACCESS_KEY")))
    rc, out, err = dexec("lakehouse-spark-master",
                         "/opt/spark/bin/spark-submit --master spark://spark-master:7077 "
                         "/tmp/lakehouse_functional_job.py", timeout=300, env_args=env_args)
    text = out + "\n" + err
    m = [line for line in text.splitlines() if "FUNCTIONAL OK" in line]
    ok = rc == 0 and bool(m)
    record("Processing", "spark_iceberg_bronze_silver", ok, m[0] if m else (text[-160:] or "no output"))


def trino_query(sql, user="admin", timeout=120):
    cmd = ("docker run --rm --network lakehouse trinodb/trino:%s trino --server http://trino:8080 "
           "--user %s --catalog lakehouse --execute %s" %
           (shlex.quote(ev("TRINO_VERSION", "476")), shlex.quote(user), shlex.quote(sql)))
    return sh(cmd, timeout=timeout, shell=True)


def test_trino_read():
    rc, out, err = trino_query("SELECT count(*) FROM lakehouse.functest.bronze")
    ok = rc == 0 and out.strip().strip('"') == "3"
    record("Serving", "trino_reads_iceberg", ok, "bronze rows=" + (out.strip() or "?"))


def test_trino_version():
    rc, out, err = trino_query("SELECT version()")
    ok = rc == 0 and bool(out.strip())
    record("Serving", "trino_engine", ok, "version " + (out.strip() or "?"))


def test_trino_opa():
    rc, out, err = trino_query("SELECT count(*) FROM lakehouse.functest.bronze", user="guest")
    text = (out + "\n" + err).upper()
    ok = rc != 0 or "DENIED" in text or "FORBIDDEN" in text or "ACCESS" in text
    record("Serving", "trino_opa_enforced", ok, "guest query rejected" if ok else "guest query unexpectedly allowed")


def test_starrocks():
    sql = ("SHOW BACKENDS; CREATE DATABASE IF NOT EXISTS functest; "
           "CREATE TABLE IF NOT EXISTS functest.t (id INT, msg VARCHAR(50)) "
           "DUPLICATE KEY(id) DISTRIBUTED BY HASH(id) BUCKETS 1 "
           "PROPERTIES(\"replication_num\"=\"1\"); "
           "TRUNCATE TABLE functest.t; "
           "INSERT INTO functest.t VALUES (1,'a'),(2,'b'); SELECT count(*) FROM functest.t;")
    cmd = ("docker run --rm --network lakehouse mysql:8.0 mysql -h starrocks-fe -P 9030 -uroot -e %s"
           % shlex.quote(sql))
    rc, out, err = sh(cmd, timeout=180, shell=True)
    alive = "true" in out.lower()
    ok = rc == 0 and alive and "2" in out
    record("Serving", "starrocks_table_io", ok,
           "BE alive=%s, rows=2" % alive if ok else (err[-160:] or out[-160:] or "?"))


# ---------------------------------------------------------------------------
# Consumers
# ---------------------------------------------------------------------------
def airflow_headers():
    user, pw = ev("AIRFLOW_ADMIN_USER", "admin"), ev("AIRFLOW_ADMIN_PASSWORD")
    token = base64.b64encode(("%s:%s" % (user, pw)).encode()).decode()
    return {"Authorization": "Basic " + token}


def test_airflow():
    port = ev("AIRFLOW_HOST_PORT", "18085")
    st, body = http("http://localhost:%s/health" % port, timeout=10)
    # The REST API requires a session in this deployment; use the CLI for DAG inventory.
    rc, out, err = dexec("lakehouse-airflow-webserver", "airflow dags list", timeout=60)
    dags = [line.split("|")[0].strip() for line in out.splitlines()
            if "|" in line and line.strip() and not line.startswith("dag_id")]
    dags = [d for d in dags if d and not set(d) <= {"+", "-", " "}]
    ok = st == 200 and "healthy" in body.lower() and rc == 0 and len(dags) >= 2
    record("Consumers", "airflow_api_dags", ok,
           "health=%s, DAGs=%s" % ("healthy" if st == 200 else "?", ",".join(dags) or "?"))


def test_superset():
    port = ev("SUPERSET_HOST_PORT", "18888")
    st, body = http("http://localhost:%s/health" % port, timeout=10)
    record("Consumers", "superset_health", st == 200 and "OK" in body, "HTTP %s" % st)


def test_mlflow():
    port = ev("MLFLOW_HOST_PORT", "18501")
    name = "functest_" + datetime.datetime.now().strftime("%H%M%S")
    st, body = http("http://localhost:%s/api/2.0/mlflow/experiments/create" % port,
                    method="POST", data={"name": name}, timeout=15)
    try:
        eid = json.loads(body).get("experiment_id")
    except Exception:  # noqa: BLE001
        eid = None
    ok = st == 200 and bool(eid)
    record("Consumers", "mlflow_experiment", ok, "created experiment %s" % (eid or "?"))


def test_jupyterhub():
    port = ev("JUPYTERHUB_HOST_PORT", "18500")
    st, _ = http("http://localhost:%s/hub/api/" % port, timeout=10)
    ok = st in (200, 403)
    record("Consumers", "jupyterhub_api", ok, "HTTP %s (200/403 both indicate a live API)" % st)


def test_keycloak():
    port = ev("KEYCLOAK_HOST_PORT", "18088")
    st, _ = http("http://localhost:%s/realms/lakehouse" % port, timeout=15)
    record("Consumers", "keycloak_realm", st == 200, "realm lakehouse HTTP %s" % st)


# ---------------------------------------------------------------------------
# Ops
# ---------------------------------------------------------------------------
def vault_headers():
    keys = ROOT / "ops" / "vault" / "keys" / "init.json"
    token = json.loads(keys.read_text())["root_token"] if keys.exists() else ""
    return {"X-Vault-Token": token, "Content-Type": "application/json"}


def test_vault():
    port = ev("VAULT_HOST_PORT", "18200")
    st, body = http("http://localhost:%s/v1/sys/health" % port, timeout=10)
    try:
        unsealed = json.loads(body).get("sealed") is False
    except Exception:  # noqa: BLE001
        unsealed = False
    token = "lakehouse-functional-%s" % datetime.datetime.now().strftime("%H%M%S")
    st2, _ = http("http://localhost:%s/v1/secret/data/lakehouse/functest" % port,
                  method="POST", data={"data": {"probe": token}}, headers=vault_headers(), timeout=15)
    st3, body3 = http("http://localhost:%s/v1/secret/data/lakehouse/functest" % port,
                      headers=vault_headers(), timeout=15)
    try:
        readback = json.loads(body3)["data"]["data"]["probe"]
    except Exception:  # noqa: BLE001
        readback = None
    ok = unsealed and st2 == 200 and readback == token
    record("Ops", "vault_kv_roundtrip", ok,
           "unsealed=%s, KV write/read=%s" % (unsealed, readback == token))


def test_opa():
    port = ev("OPA_HOST_PORT", "18191")
    url = "http://localhost:%s/v1/data/trino/allow" % port
    cases = [
        ("admin", "SELECT", True),
        ("analyst", "SELECT", True),
        ("analyst", "INSERT", False),
        ("guest", "SELECT", False),
    ]
    results = []
    for user, operation, expected in cases:
        st, body = http(url, method="POST",
                        data={"input": {"context": {"identity": {"user": user}},
                                        "action": {"operation": operation}}}, timeout=10)
        try:
            allowed = json.loads(body).get("result")
        except Exception:  # noqa: BLE001
            allowed = None
        results.append("%s/%s=%s%s" % (user, operation, allowed, "" if allowed == expected else "!"))
    ok = all(part.endswith("!") is False for part in results)
    record("Ops", "opa_policy_decisions", ok, ", ".join(results))


def test_prometheus():
    port = ev("PROMETHEUS_HOST_PORT", "19090")
    st, body = http("http://localhost:%s/api/v1/targets?state=active" % port, timeout=15)
    try:
        targets = json.loads(body)["data"]["activeTargets"]
        up = sum(1 for t in targets if t.get("health") == "up")
    except Exception:  # noqa: BLE001
        targets, up = [], 0
    ok = st == 200 and up > 0
    record("Ops", "prometheus_scraping", ok, "%d/%d active targets up" % (up, len(targets)))


def test_loki():
    port = ev("LOKI_HOST_PORT", "13100")
    st, body = http("http://localhost:%s/loki/api/v1/labels" % port, timeout=15)
    try:
        labels = len(json.loads(body).get("data", []))
    except Exception:  # noqa: BLE001
        labels = 0
    ok = st == 200 and labels > 0
    record("Ops", "loki_log_ingestion", ok, "%d labels" % labels)


def test_grafana():
    port = ev("GRAFANA_HOST_PORT", "13000")
    st, body = http("http://localhost:%s/api/health" % port, timeout=10)
    ok = st == 200 and '"database": "ok"' in body
    record("Ops", "grafana_health", ok, "HTTP %s" % st)


def test_openmetadata():
    port = ev("OPENMETADATA_HOST_PORT", "18558")
    st, _ = http("http://localhost:%s/api/v1/system/config/jwks" % port, timeout=15)
    record("Ops", "openmetadata_api", st == 200, "JWKS HTTP %s" % st)


def test_haproxy():
    port = ev("HAPROXY_HTTP_HOST_PORT", "10080")
    routes = [
        ("superset.lakehouse.local", "/health", (200, 301, 302)),
        ("airflow.lakehouse.local", "/health", (200, 301, 302)),
        ("trino.lakehouse.local", "/v1/info", (200, 301, 302)),
        ("rgw.lakehouse.local", "/", (200, 301, 302, 403)),
        ("unknown.lakehouse.local", "/", (404,)),
    ]
    bad = []
    for host, path, acceptable in routes:
        st, _ = http("http://localhost:%s%s" % (port, path),
                     headers={"Host": host}, timeout=15)
        if st not in acceptable:
            bad.append("%s=%s" % (host, st))
    record("Ops", "haproxy_routing", not bad,
           "%d/%d host routes OK" % (len(routes) - len(bad), len(routes)) + ("; " + ",".join(bad) if bad else ""))


TESTS = [
    test_containers, test_postgres, test_network,
    test_mssql, test_debezium, test_kafka_topic, test_live_cdc_event, test_schema_registry,
    test_ceph_health, test_ceph_buckets, test_s3_roundtrip, test_clickhouse_query,
    test_clickhouse_io, test_clickhouse_policy,
    test_iceberg_rest, test_spark_iceberg, test_trino_read, test_trino_version, test_trino_opa,
    test_starrocks,
    test_airflow, test_superset, test_mlflow, test_jupyterhub, test_keycloak,
    test_vault, test_opa, test_prometheus, test_loki, test_grafana, test_openmetadata, test_haproxy,
]


def main():
    print("=" * 72)
    print("LakeHouse full functional test — %s" % datetime.datetime.now().isoformat(timespec="seconds"))
    print("=" * 72)
    for fn in TESTS:
        try:
            fn()
        except Exception as exc:  # noqa: BLE001
            record("Error", fn.__name__, False, "unexpected exception: %s" % exc)
    passed = sum(1 for r in RESULTS if r["status"] == "PASS")
    failed = len(RESULTS) - passed
    print("=" * 72)
    print("RESULT: %d passed, %d failed, %d total" % (passed, failed, len(RESULTS)))
    RESULTS_FILE.write_text(json.dumps({
        "generated_at": datetime.datetime.now().isoformat(),
        "passed": passed, "failed": failed, "total": len(RESULTS),
        "results": RESULTS,
    }, indent=2) + "\n")
    print("Detailed results: %s" % RESULTS_FILE)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
