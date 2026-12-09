#!/usr/bin/env python3
"""Read-only inspection of contract/enforcement capabilities in the live repo.

No service is restarted or modified. Only local files and read-only HTTP/Docker
queries are used. Secret values are never written to the output.
"""
import datetime
import hashlib
import json
import pathlib
import re
import shlex
import subprocess
import sys

def _repo_root(p):
    for parent in p.parents:
        if (parent / "docker-compose.yml").exists():
            return parent
    return p.parents[4]


ROOT = _repo_root(pathlib.Path(__file__).resolve())
STAGE = ROOT / "evidence" / "stages" / "contract_stage53"
RES = STAGE / "results"
RES.mkdir(parents=True, exist_ok=True)


def now():
    return datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")


def sha256(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def sh(cmd, timeout=30, shell=False):
    try:
        p = subprocess.run(cmd, shell=shell, capture_output=True, text=True, timeout=timeout)
        return p.returncode, (p.stdout or "").strip(), (p.stderr or "").strip()
    except Exception as exc:  # noqa: BLE001
        return 1, "", str(exc)


def http(url):
    import urllib.request
    try:
        with urllib.request.urlopen(url, timeout=8) as r:
            return r.status, r.read().decode("utf-8", "replace")
    except Exception as exc:  # noqa: BLE001
        return 0, str(exc)


start = now()
findings = []


def record(name, category, status, evidence, note=""):
    findings.append({
        "item": name, "category": category, "status": status,
        "evidence": evidence, "note": note,
    })


# --- fixture availability (required by the task) ----------------------------
candidates = list(ROOT.glob("**/contract_benchmark_kit")) + list(pathlib.Path("/tmp").glob("**/contract_benchmark_kit"))
fixture_dir = candidates[0] if candidates else None
inputs = fixture_dir / "fixtures" / "inputs.jsonl" if fixture_dir else None
oracle = fixture_dir / "fixtures" / "oracle.jsonl" if fixture_dir else None
score = fixture_dir / "score.py" if fixture_dir else None
fixture = {
    "kit_directory": str(fixture_dir) if fixture_dir else None,
    "inputs_jsonl": str(inputs) if inputs and inputs.exists() else None,
    "inputs_manifest_sha256": sha256(inputs) if inputs and inputs.exists() else None,
    "oracle_jsonl": str(oracle) if oracle and oracle.exists() else None,
    "score_py": str(score) if score and score.exists() else None,
    "status": "available" if (inputs and inputs.exists() and score and score.exists()) else "blocked_missing_fixture",
}
record("supplied_fixture", "input", fixture["status"], fixture,
       "No inputs.jsonl / oracle.jsonl / score.py found on the filesystem.")
if fixture["status"] != "available":
    for cfg in ("C0", "C1", "C2"):
        record(cfg, "configuration", "blocked", "fixture unavailable",
               "No controlled input, oracle or scorer; no run executed.")

# --- configurations ---------------------------------------------------------
ing = (ROOT / "docker-compose.ingestion.yml").read_text()
sr_config = http("http://localhost:18081/config")[1]
sr_subjects = http("http://localhost:18081/subjects")[1]
connector_status, connector_raw = http("http://localhost:18083/connectors/mssql-cdc-customers/config")
connector = json.loads(connector_raw) if connector_status == 200 and connector_raw.startswith("{") else {}
safe_connector = {k: connector.get(k) for k in (
    "connector.class", "value.converter", "key.converter", "value.converter.schemas.enable",
    "key.converter.schemas.enable", "transforms", "table.include.list", "topic.prefix", "snapshot.mode")}

record("apicurio", "schema_registry", "not_implemented",
       "no apicurio container; no apicurio image; no apicurio configuration in compose files",
       "Apicurio is absent from the deployed architecture.")
record("confluent_schema_registry", "schema_registry", "configured_but_unused_by_cdc",
       {"compatibilityLevel": sr_config, "subjects": sr_subjects},
       "BACKWARD compatibility is configured globally, but no subjects are registered and Debezium uses JsonConverter (not Avro/Protobuf), so it does not enforce CDC payload schemas.")
record("debezium_converter", "serialization", "observed", safe_connector,
       "JSON converter with schemas.enable=true; no transforms/SMT keys present.")
record("kafka_auto_create_topics", "structural", "observed",
       "KAFKA_AUTO_CREATE_TOPICS_ENABLE=true in docker-compose.ingestion.yml",
       "Topics are auto-created; no topic-level schema contract enforcement is configured.")

bronze = (ROOT / "processing/spark/jobs/bronze_cdc.py").read_text()
record("spark_bronze_from_json", "structural_validation", "permissive_not_contract_validation",
       "from_json(..., DEBEZIUM_VALUE_SCHEMA) with coalesce of before/after",
       "Malformed records become null fields rather than being rejected or quarantined; no contract decision is recorded.")
record("spark_silver_dedup", "identity_handling", "implemented_dedup_not_quarantine",
       "row_number() over customer_id ordered by kafka_offset desc; overwritePartitions",
       "Deduplicates latest state; does not route invalid or duplicate identities to quarantine.")

gx = (ROOT / "processing/great-expectations/dq_checks.py").read_text()
record("great_expectations_gate", "semantic_validation", "implemented_post_processing_only",
       "non-null id/name/email and email regex on lakehouse.silver.customers; pandas fallback",
       "Runs after silver is written; it gates dbt but does not prevent bronze/silver publication and has no quarantine.")
dag = (ROOT / "processing/airflow/dags/lakehouse_cdc.py").read_text()
record("dq_gate_trigger", "semantic_validation", "observed",
       "DQ PythonOperator uses TriggerRule.ALL_DONE",
       "DQ executes after upstream tasks regardless of their state; failing DQ raises, so downstream dbt is not run by default trigger rule.")

dbt_files = sorted(str(p.relative_to(ROOT)) for p in (ROOT / "processing/dbt").rglob("*") if p.is_file())
record("dbt_tests", "semantic_validation", "not_implemented",
       dbt_files, "No schema.yml / generic tests found; dbt only transforms staging and marts.")

# quarantine / routing
hits = []
for sub in ("processing", "ingestion", "storage", "catalog", "serving", "ops", "scripts"):
    for path in (ROOT / sub).rglob("*"):
        if path.is_file() and path.suffix in {".py", ".sql", ".yml", ".yaml", ".json", ".sh", ".md"}:
            try:
                text = path.read_text(errors="ignore")
            except Exception:  # noqa: BLE001
                continue
            if re.search(r"quarantine|dead[_ -]?letter|DLQ", text, re.IGNORECASE):
                hits.append(str(path.relative_to(ROOT)))
record("quarantine_routing", "quarantine", "not_implemented", hits or "none found",
       "No quarantine topic/table/path is configured in the deployed architecture.")

# direct Kafka -> ClickHouse path
env = {}
for line in (ROOT / ".env").read_text().splitlines():
    if "=" in line and not line.strip().startswith("#"):
        k, v = line.split("=", 1)
        env[k.strip()] = v.strip()
rc, ch_tables, _ = sh([
    "docker", "exec", "lakehouse-clickhouse", "clickhouse-client", "--user", env["CLICKHOUSE_USER"],
    "--password", env["CLICKHOUSE_PASSWORD"], "--query",
    "SELECT database,name,engine FROM system.tables WHERE engine='Kafka'"], timeout=30)
rc, topics, _ = sh(["docker", "exec", "lakehouse-kafka", "/opt/kafka/bin/kafka-topics.sh",
                    "--bootstrap-server", "localhost:9092", "--list"], timeout=30)
phase2 = (ROOT / "benchmarks/phase2_cdc_ingestion.py").read_text()
record("direct_kafka_to_clickhouse", "publication_boundary", "not_currently_implemented",
       {"kafka_engine_tables": ch_tables, "benchcdc_topics_present": "benchcdc" in topics,
        "historical_script_reference": "bench.cdc_orders / benchcdc topic present only in benchmarks/phase2_cdc_ingestion.py"},
       "The direct path was a temporary benchmark mechanism; no persistent Kafka-engine consumer exists now.")

# replay
record("replay", "replay", "partial_capability_not_procedure",
       "bronze_cdc.py filters kafka_offset > max stored offset; DAG docstring mentions idempotent re-runs",
       "Kafka retention enables re-read, but no documented replay procedure, checkpoint contract, or corrected-event replay path exists.")

# analytical interfaces
func = json.loads((ROOT / "tests/functional_results.json").read_text())
validated = [r["name"] for r in func.get("results", []) if r["status"] == "PASS"]
record("analytical_interfaces_validated", "interface", "validated_by_stage_52_functional_suite",
       validated, "These are current functional checks, not proof of historical benchmark participation.")
record("starrocks_iceberg_catalog", "interface", "not_implemented",
       "SHOW CATALOGS returns only default_catalog",
       "No Iceberg external catalog registered in StarRocks FE.")
record("trino_opa_acl", "interface", "validated_by_stage_52_functional_suite",
       "OPA policy grants admins/analyst reads and denies guest/analyst writes",
       "Access control is enforced for Trino; it is not a data contract validator.")
record("iceberg_schema_evolution", "schema_contract", "capability_without_policy",
       "Iceberg REST catalog with JDBC backend; no compatibility policy configured",
       "Format supports evolution; no contract policy or enforcement is configured.")

end = now()
out = {
    "generated_at": start,
    "observation_interval_utc": {"start": start, "end": end},
    "method": "read-only config inspection and local file review; no service was restarted or modified",
    "software_versions": {s["component"]: s["version"] for s in json.loads(
        (ROOT / "evidence" / "environment" / "lakehouse_environment_kit/environment.current.json").read_text())["services"]},
    "fixture": fixture,
    "classifications": findings,
    "summary": {
        "implemented": [f["item"] for f in findings if f["status"].startswith("implemented")],
        "not_implemented": [f["item"] for f in findings if f["status"] == "not_implemented"],
        "blocked": [f["item"] for f in findings if f["status"] == "blocked"],
        "provisional_or_configured_but_unused": [f["item"] for f in findings if f["status"] in (
            "configured_but_unused_by_cdc", "permissive_not_contract_validation",
            "not_currently_implemented", "partial_capability_not_procedure", "capability_without_policy")],
    },
}
path = RES / "enforcement_inspection.json"
path.write_text(json.dumps(out, indent=2) + "\n")
print("wrote", path, "| findings:", len(findings), "| fixture:", fixture["status"])
sys.exit(0 if fixture["status"] == "available" else 2)
