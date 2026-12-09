#!/usr/bin/env python3
"""Rebuild the sanitized current-environment inventory manifest from preserved evidence.

No network access, no Docker queries and no absolute paths are used. All inputs are
explicitly selectable so the manifest can be reconstructed from the packaged evidence.

Usage:
  python3 build_current_manifest.py \
      --evidence-dir evidence/current-env-01 \
      --inventory evidence/current-env-01/container-inventory.json \
      --output environment.current.json

Optional:
  --capture-date <iso8601>   reproducible timestamp (otherwise reused from --output if present)
  --repo-root <path>         only needed by --refresh-dataset-manifests
  --refresh-dataset-manifests  regenerate dataset/query manifests (explicit opt-in; requires repo-root)
"""
import argparse
import datetime
import hashlib
import json
import pathlib
import sys


def sha256(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def parse_args():
    kit = pathlib.Path(__file__).resolve().parent
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--evidence-dir", type=pathlib.Path, default=kit / "evidence" / "current-env-01")
    p.add_argument("--inventory", type=pathlib.Path, default=None,
                   help="sanitized container inventory JSON (default: <evidence-dir>/container-inventory.json)")
    p.add_argument("--output", type=pathlib.Path, default=kit / "environment.current.json")
    p.add_argument("--historical-parameters", type=pathlib.Path, default=None,
                   help="reported parameters JSON (default: <evidence-dir>/reported-original-parameters.json)")
    p.add_argument("--roundtrip", type=pathlib.Path, default=None,
                   help="HTTP application round-trip evidence (default: <evidence-dir>/http-app-roundtrip.json)")
    p.add_argument("--capture-date", type=str, default=None)
    p.add_argument("--repo-root", type=pathlib.Path, default=None)
    p.add_argument("--refresh-dataset-manifests", action="store_true")
    return p.parse_args()


def main():
    a = parse_args()
    evidence = a.evidence_dir.resolve()
    inventory_path = (a.inventory or evidence / "container-inventory.json").resolve()
    params_path = (a.historical_parameters or evidence / "reported-original-parameters.json").resolve()
    roundtrip_path = (a.roundtrip or evidence / "http-app-roundtrip.json").resolve()
    output = a.output.resolve()

    for path in (evidence, inventory_path, params_path, roundtrip_path):
        if not path.exists():
            print("missing input: %s" % path, file=sys.stderr)
            return 2

    if a.refresh_dataset_manifests:
        if a.repo_root is None:
            print("--refresh-dataset-manifests requires --repo-root", file=sys.stderr)
            return 2
        root = a.repo_root.resolve()
        data_files = sorted((root / "benchmarks" / "data").glob("*.csv"))
        (evidence / "dataset-manifest.json").write_text(json.dumps({
            "scope": "current environment capture; not historical benchmark proof",
            "files": [{"file": str(f.relative_to(root)), "bytes": f.stat().st_size, "sha256": sha256(f)}
                      for f in data_files],
        }, indent=2) + "\n")
        query_names = ["phase1_query_latency.py", "phase1_loadtest.js",
                       "phase2_cdc_ingestion.py", "phase3_failover.py"]
        (evidence / "query-bundle-manifest.json").write_text(json.dumps({
            "scope": "current environment capture; not historical benchmark proof",
            "files": [{"file": str((root / "benchmarks" / n).relative_to(root)), "sha256": sha256(root / "benchmarks" / n)}
                      for n in query_names],
        }, indent=2) + "\n")

    host = json.loads((evidence / "host.json").read_text())
    inv = json.loads(inventory_path.read_text())
    params = json.loads(params_path.read_text())
    rt = json.loads(roundtrip_path.read_text())
    h = host["host"]
    disk = next((d["size"] for d in host.get("block_devices", []) if d.get("type") == "disk"), None)

    if a.capture_date:
        capture_date = a.capture_date
    elif output.exists():
        capture_date = json.loads(output.read_text()).get("capture_date_utc") or datetime.datetime.now(
            datetime.timezone.utc).isoformat()
    else:
        capture_date = datetime.datetime.now(datetime.timezone.utc).isoformat()

    packaged = [
        ("evidence/current-env-01/host.json", "host hardware/cgroup capture (sanitized)"),
        ("evidence/current-env-01/SHA256SUMS", "checksum file for host.json"),
        ("evidence/current-env-01/dataset-manifest.json", "dataset artifact hashes"),
        ("evidence/current-env-01/query-bundle-manifest.json", "query bundle artifact hashes"),
        ("evidence/current-env-01/container-inventory.json", "sanitized live-service inventory"),
        ("evidence/current-env-01/reported-original-parameters.json", "unverified reported parameters"),
        ("evidence/current-env-01/http-app-roundtrip.json", "HTTP application round-trip provenance"),
    ]
    artifacts = []
    for rel, desc in packaged:
        path = evidence.parent.parent / rel
        if path.exists():
            artifacts.append({"file": rel, "sha256": sha256(path), "scope": "packaged",
                              "status": "verified_current", "description": desc})

    dataset_hash = hashlib.sha256((evidence / "dataset-manifest.json").read_bytes()).hexdigest()
    query_hash = hashlib.sha256((evidence / "query-bundle-manifest.json").read_bytes()).hexdigest()

    manifest = {
        "schema_version": 2,
        "manifest_class": "inventory",
        "experiment_id": "current-capture-20261201-01",
        "environment_id": "env-current-20261201-01",
        "capture_date_utc": capture_date,
        "historical_environment_verified": False,
        "evidence_status": "current_inventory_only",
        "classification": {
            "class": "inventory",
            "original_benchmark_participation": "not_established",
            "note": "Documents the current live deployment only; it is not historical benchmark proof.",
        },
        "baseline": "not_applicable",
        "hosts": [{
            "alias": "host-01",
            "capture_refs": ["evidence/current-env-01/host.json",
                             "evidence/current-env-01/container-inventory.json"],
            "observed_hardware": {
                "os": h["os"], "kernel": h["kernel"], "architecture": h["architecture"],
                "cpu_model": h["cpu_model"], "logical_cpus_visible": h["logical_cpus_visible"],
                "affinity_cpu_count": h["affinity_cpu_count"],
                "memory_bytes_reported": h["memory_bytes_reported"],
                "status": "verified_current",
            },
            "host_capacity": {
                "logical_cpus_visible": h["logical_cpus_visible"],
                "affinity_cpu_count": h["affinity_cpu_count"],
                "memory_bytes_reported": h["memory_bytes_reported"],
                "persistent_storage_bytes": disk,
                "status": "verified_current",
                "note": "Observed capacity only; never assigned as an enforced benchmark budget.",
            },
            "effective_constraints": dict(inv["effective_constraints"], status="verified_current"),
            "runtime_observed": "docker",
            "runtime_version": "29.10.0",
            "observed_container_count": len(inv["services"]),
        }],
        "orchestrator": {
            "name": "Docker Compose", "version": "v5.8.0",
            "role": "deployment_mechanism_not_cluster_orchestrator", "status": "verified_current",
        },
        "services": inv["services"],
        "network": {
            "bandwidth_bps": "not_measured",
            "bandwidth_bps_status": "not_measured",
            "http_app_round_trip_ms": rt["value_ms"],
            "http_app_round_trip_provenance": {
                "unit": rt["unit"], "method": rt["method"], "samples_s": rt["samples_s"],
                "redactions": rt["redactions"], "status": "verified_current",
            },
            "topology_description": ("Single Docker bridge network on one host; %d live containers. "
                                     "Endpoint addresses and host ports are intentionally omitted from this export."
                                     % len(inv["services"])),
            "topology_status": "verified_current",
        },
        "workload": {
            "generator_host_alias": "host-01",
            "dataset_manifest_sha256": dataset_hash,
            "query_bundle_sha256": query_hash,
            "cache_policy": "not_verified",
            "measurement_boundary": "Client-observed wall-clock latency recorded by the benchmark scripts.",
            "clock_sync_method": "not_verified_no_ntp_active",
            "status": "reported_unverified",
        },
        "experimental_resource_budget": {
            "status": "not_specified",
            "cpu_cores": "not_specified",
            "memory_bytes": "not_specified",
            "persistent_storage_bytes": "not_specified",
            "shared_services_accounting": "not_specified",
            "note": ("No controlled experiment was selected. Host capacity is deliberately NOT copied here; "
                     "a prospective experiment manifest must supply an explicit, enforced budget."),
        },
        "reported_original_parameters": {
            "value": params["reported_original_parameters"],
            "status": "reported_unverified",
        },
        "architecture_only_parameters": {
            "value": params["architecture_only_parameters"],
            "status": "reported_unverified",
        },
        "artifact_hashes": artifacts,
        "deviations_from_original": [
            "Historical manifests were preserved byte-for-byte and are not modified by this generator.",
            "Ceph and StarRocks volumes were reset on 2026-12-01; this is a fresh live stack.",
            "Rendered runtime configs contain credentials and were inspected locally but excluded from the export.",
        ],
        "review_status": "inventory_capture",
        "capture_notes": [
            "This manifest documents the CURRENT live stack; it is not historical benchmark proof.",
            "The HTTP value is an application-level HTTP round-trip measurement, not ICMP RTT; internal endpoint identifiers were redacted.",
            "Configured container limits and effective host constraints are recorded separately from experimental budgets.",
            "No service is claimed to have participated in the original benchmarks.",
        ],
    }
    output.write_text(json.dumps(manifest, indent=2) + "\n")
    print("wrote %s (%d services, %d packaged artifacts)" % (output, len(manifest["services"]), len(artifacts)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
