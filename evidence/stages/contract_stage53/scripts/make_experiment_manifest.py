#!/usr/bin/env python3
"""Create the experiment-specific environment manifest for Stage 5.3.A.

It inherits the verified current inventory but is classified as a prospective
experiment. No experiment measurement is fabricated.
"""
import hashlib
import json
import pathlib
import sys

def _repo_root(p):
    for parent in p.parents:
        if (parent / "docker-compose.yml").exists():
            return parent
    return p.parents[4]


ROOT = _repo_root(pathlib.Path(__file__).resolve())
STAGE = ROOT / "evidence" / "stages" / "contract_stage53"
RES = STAGE / "results"


def sha256(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


inspection = json.loads((RES / "enforcement_inspection.json").read_text())
current = json.loads((ROOT / "evidence" / "environment" / "lakehouse_environment_kit/environment.current.json").read_text())

packaged = [
    ("results/enforcement_inspection.json", "read-only enforcement inspection"),
    ("results/fixture-status.json", "fixture availability record"),
    ("results/preserved_baseline.sha256", "baseline hashes of preserved evidence"),
    ("results/contract_validation_results.json", "C0/C1/C2 blocked results"),
]

# Inherited host capture refs must resolve inside this experiment package.
import shutil  # noqa: E402
for ref in ("host.json", "SHA256SUMS", "container-inventory.json"):
    src = ROOT / "evidence" / "environment" / "lakehouse_environment_kit/evidence/current-env-01" / ref
    dst = STAGE / "evidence/current-env-01" / ref
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(src, dst)
    packaged.append(("evidence/current-env-01/" + ref, "inherited sanitized host evidence"))

manifest = {
    "schema_version": 2,
    "manifest_class": "prospective_experiment",
    "experiment_id": "stage53a-contract-validation-20261201",
    "environment_id": "env-stage53a-contract-20261201",
    "capture_date_utc": inspection["observation_interval_utc"]["start"],
    "historical_environment_verified": False,
    "evidence_status": "not_specified",
    "classification": {
        "class": "prospective_experiment",
        "original_benchmark_participation": "not_established",
        "note": "Experiment plan only; no controlled run was executed because the supplied fixture was absent.",
    },
    "baseline": "not_applicable",
    "hosts": current["hosts"],
    "orchestrator": current["orchestrator"],
    "services": current["services"],
    "network": dict(current["network"], topology_description=(
        "No new network measurement was made for this experiment. "
        "HTTP application round-trip value is inherited from the current inventory.")),
    "workload": {
        "generator_host_alias": "host-01",
        # This digest is of the fixture-availability record, not of input records.
        "dataset_manifest_sha256": sha256(RES / "fixture-status.json"),
        "query_bundle_sha256": current["workload"]["query_bundle_sha256"],
        "cache_policy": "not_verified",
        "measurement_boundary": "Planned: client-visible analytical result and Kafka offset boundary; not executed.",
        "clock_sync_method": "not_verified_no_ntp_active",
        "status": "not_verified",
    },
    "experimental_resource_budget": {
        "status": "not_specified",
        "cpu_cores": "not_specified",
        "memory_bytes": "not_specified",
        "persistent_storage_bytes": "not_specified",
        "shared_services_accounting": "not_specified",
        "note": "Isolated synthetic paths were not created; no enforced experimental budget was applied.",
    },
    "experimental_protocol": {
        "status": "not_executed",
        "configurations": ["C0", "C1", "C2"],
        "pilot_repetitions_per_configuration": 5,
        "fixture_required": ["fixtures/inputs.jsonl", "fixtures/oracle.jsonl", "score.py"],
        "fixture_available": False,
        "scenarios_planned": [
            "mixed_valid_invalid", "duplicate_event_identity", "referential_integrity_failure",
            "dataset_level_integrity_failure", "compatible_schema_evolution",
            "incompatible_schema_evolution", "corrected_event_replay",
        ],
        "publication_paths_planned": ["direct Kafka -> ClickHouse", "Kafka -> Spark -> Iceberg -> Trino/StarRocks"],
        "note": "Oracle is kept separate from the system under test by design; no oracle was provided.",
    },
    "reported_original_parameters": current.get("reported_original_parameters", {"value": {}, "status": "reported_unverified"}),
    "architecture_only_parameters": current.get("architecture_only_parameters", {"value": {}, "status": "reported_unverified"}),
    "artifact_hashes": [
        {"file": rel, "sha256": sha256(STAGE / rel), "scope": "packaged",
         "status": "verified_current", "description": desc}
        for rel, desc in packaged
    ],
    "deviations_from_original": [
        "No supplied contract_benchmark_kit fixture was present; no configuration comparison was executed.",
        "No Apicurio service exists in the deployed architecture; Confluent Schema Registry has no registered subjects.",
        "The direct Kafka-to-ClickHouse path is not currently implemented as a persistent contract boundary.",
    ],
    "review_status": "incomplete",
    "capture_notes": [
        "Host, service and orchestrator facts are inherited from the preserved current inventory.",
        "The workload dataset digest is a hash of the fixture-availability record, not of input records.",
        "No validation decision, score, visibility observation, quarantine count or timing was fabricated.",
    ],
}

out = STAGE / "manifests" / "environment.contract-experiment.json"
out.write_text(json.dumps(manifest, indent=2) + "\n")
print("wrote", out)
sys.exit(0)
