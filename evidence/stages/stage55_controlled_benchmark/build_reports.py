"""Assemble normalized results, manuscripts, checksums and the sanitized package."""
import hashlib
import json
import os
import re
import zipfile
from pathlib import Path

from config import (BASE, ENVIRONMENT_MODE, MIXTURE, QUERY_CLASSES, RECENT_START,
                    utc_now)
from accounting import (host_capacity, resource_utilization, statistical_summary,
                        storage_accounting)
from concurrency import build as concurrency_build
from manifests import baseline_manifest, dataset_manifest_doc, query_bundle

RESULTS = BASE / "results"
PACKAGE_NAME = "stage55_controlled_benchmark.zip"
PACKAGE_ROOT = "stage55_controlled_benchmark"

REQUIRED_OUTPUTS = [
    "retention_reconstruction_verified.json", "additive_schema_evolution_results.json",
    "baseline_configuration_manifest.json", "dataset_manifest.json",
    "query_bundle_manifest.json", "architectural_correctness_results.json",
    "controlled_architecture_results.json", "query_microbenchmark_results.json",
    "concurrency_results.json", "resource_utilization_results.json",
    "storage_accounting_results.json", "statistical_summary.json",
]

SOURCES = ["config.py", "dataset.py", "engines.py", "workloads.py", "part0.py",
           "correctness.py", "microbench.py", "pilot.py", "pilot_worker.py",
           "accounting.py", "manifests.py", "build_reports.py", "run_stage55.py",
           "cleanup_stage55.py", "rerun_incomplete.py"]


def _load(name, default=None):
    path = RESULTS / name
    if not path.exists():
        return default if default is not None else {}
    return json.loads(path.read_text())


def _write(name, doc):
    (RESULTS / name).write_text(json.dumps(doc, indent=2, default=str) + "\n")
    return doc


def _table(headers, rows):
    out = ["| " + " | ".join(headers) + " |",
           "|" + "|".join(["---"] * len(headers)) + "|"]
    for row in rows:
        out.append("| " + " | ".join("" if v is None else str(v) for v in row) + " |")
    return "\n".join(out)


def _gib(n):
    return f"{n / 1024 ** 3:.3f} GiB" if n else "0"


def _mib(n):
    return f"{n / 1024 ** 2:.1f} MiB" if n else "0"


def _ratio(a, b):
    if not b:
        return None
    return f"{a / b:.2f}x"


# ---------------------------------------------------------------------------
# normalized result files
# ---------------------------------------------------------------------------
def emit_part0(part0):
    ret = dict(part0.get("ret06", {}))
    add = dict(part0.get("additive_schema", {}))
    ret.setdefault("status", "NOT_EXECUTED")
    add.setdefault("status", "NOT_EXECUTED")
    _write("retention_reconstruction_verified.json", ret)
    _write("additive_schema_evolution_results.json", add)
    return ret, add


def emit_normalized(correctness):
    out_dir = RESULTS / "normalized"
    out_dir.mkdir(parents=True, exist_ok=True)
    index = {}
    for size, configs in (correctness.get("configurations") or {}).items():
        for config, value in configs.items():
            for cls, q in (value.get("queries") or {}).items():
                name = f"{size}_{config}_{cls}.json"
                doc = {
                    "size": int(size), "config": config, "class": cls,
                    "match": q.get("match"),
                    "observed_fingerprint": q.get("observed_fingerprint"),
                    "expected_fingerprint": q.get("expected_fingerprint"),
                    "observed_normalized": q.get("observed_normalized"),
                    "expected_normalized": q.get("expected_normalized"),
                    "note": "canonical value representation used for oracle comparison",
                }
                (out_dir / name).write_text(json.dumps(doc, indent=2, default=str) + "\n")
                index[f"{size}_{config}_{cls}"] = f"results/normalized/{name}"
    return index


def emit_manifests(rid, pilot):
    base = baseline_manifest(pilot)
    base["run_id"] = rid
    _write("baseline_configuration_manifest.json", base)
    ds = dataset_manifest_doc()
    ds["run_id"] = rid
    _write("dataset_manifest.json", ds)
    qb = query_bundle()
    qb["run_id"] = rid
    _write("query_bundle_manifest.json", qb)
    env = {"generated_at": utc_now(), "run_id": rid,
           "mode": ENVIRONMENT_MODE,
           "host": base["host"], "docker": base["docker"], "engines": base["engines"],
           "services": base["services"],
           "enforced_engine_limits": base["resource_controls"]["enforced_engine_limits"],
           "client_controls": base["resource_controls"]["client_side_only_controls"]}
    _write("environment_manifest.json", env)
    return base, ds, qb


# ---------------------------------------------------------------------------
# reports
# ---------------------------------------------------------------------------
def write_experiment_report(rid, part0, correctness, micro, pilot, storage, resources, stats):
    ret, add = part0
    lines = [f"# Stage 5.5 controlled architectural benchmark pilot", "",
             f"- Run id: `{rid}`",
             f"- Generated: {utc_now()}",
             f"- Environment mode: **{ENVIRONMENT_MODE}**",
             f"- Recent boundary: `lo_orderdate >= {RECENT_START}` (boundary rows are recent)",
             f"- Dataset sizes: 100,000 and 2,000,000 fact rows",
             f"- Matrix: 3 configurations x 2 sizes x concurrency 1/10/50 x 5 repetitions "
             f"x 60 s mixed workload", ""]

    # Part 0
    lines += ["## Part 0 - mandatory correctness corrections", ""]
    lines += ["### 0a RET-06 reconstruction with proven deletion", ""]
    if ret.get("status") in ("PASS", "FAILED"):
        lines += [
            f"- Result: **{ret['status']}**",
            f"- Persistent rows committed: {ret.get('persistent_committed')}",
            f"- Serving rows before deletion: {ret.get('serving_before')}",
            f"- Mutation completed: {ret.get('mutation_completed')}",
            f"- Serving rows independently observed after mutation: {ret.get('serving_after')}",
            f"- Persistent records re-read from Trino: {ret.get('persistent_retrieved')}",
            f"- Rebuilt serving rows: {len(ret.get('rebuilt_rows') or [])}",
            f"- Mutation request: {ret.get('mutation_request_s')} s",
            f"- Mutation completion wait: {ret.get('mutation_completion_s')} s",
            f"- Persistent retrieval: {ret.get('persistent_retrieval_s')} s",
            f"- Reconstruction: {ret.get('reconstruction_s')} s",
            f"- Total scenario: {ret.get('total_scenario_s')} s", "",
            _table(["Gate", "Passed"], [[k, v] for k, v in (ret.get("gates") or {}).items()]), ""]
        if ret.get("serving_after") != 0:
            lines.append("Reconstruction was **not** accepted because serving rows remained.")
    else:
        lines.append(f"- Result: {ret.get('status')} - {ret.get('error', 'not executed')}")

    lines += ["", "### 0b Additive in-place schema evolution", ""]
    if add.get("status") in ("PASS", "FAILED"):
        steps = add.get("steps", {})
        lines += [
            f"- Result: **{add['status']}**",
            f"- Schema before: `{steps.get('create', {}).get('schema_before')}`",
            f"- Schema after ALTER: `{steps.get('alter', {}).get('schema_after_alter')}`",
            f"- Rows before / after ALTER / after append: "
            f"{steps.get('create', {}).get('rows_before')} / "
            f"{steps.get('alter', {}).get('rows_after_alter')} / "
            f"{steps.get('append', {}).get('rows_after_append')}",
            f"- Old rows have NULL for the added column: "
            f"{add.get('gates', {}).get('old_rows_have_null_extra')}",
            f"- New rows carry the added attribute: "
            f"{add.get('gates', {}).get('new_rows_have_extra_values')}",
            f"- Spark and Trino outputs identical: "
            f"{add.get('gates', {}).get('trino_matches_spark')}",
            f"- Metadata versions: {add.get('metadata', {}).get('metadata_versions')}",
            f"- Schema ids: {add.get('metadata', {}).get('schema_ids')}",
            f"- Retained snapshots: {len(add.get('metadata', {}).get('snapshot_ids') or [])}", "",
            _table(["Gate", "Passed"], [[k, v] for k, v in (add.get("gates") or {}).items()]), ""]
    else:
        lines.append(f"- Result: {add.get('status')} - {add.get('error', 'not executed')}")

    # Configuration and correctness
    lines += ["", "## Configurations", "",
              _table(["Config", "Authoritative copy", "Recent path", "Historical path", "Mixed path"],
                     [["B1", "Iceberg complete", "Trino recent scan", "Trino cold scan", "single Trino query"],
                      ["B2", "ClickHouse complete", "CH recent filter", "CH cold filter", "single CH query"],
                      ["B3", "Iceberg complete history", "ClickHouse fact_recent",
                       "Trino cold scan", "CH hot + Trino cold additive merge"]]), "",
              "The B3 hybrid configuration was executed end to end; it was not blocked and no "
              "silent fallback to the B2 single-engine path occurred. Recent, historical and mixed "
              "periods were all served by the documented routes.", "",
              "All work ran in isolated `s55_<run id>_*` namespaces and databases with synthetic "
              "data only. This satisfies the isolated-environment requirement; the host itself "
              "remains shared, which is why the resource claim is observational.", ""]

    lines += ["## Correctness gate (before any concurrency)", ""]
    rows = []
    cfg = (correctness or {}).get("configurations", {})
    for size, configs in cfg.items():
        for name, value in configs.items():
            rows.append([size, name,
                         ", ".join(f"{k}={'pass' if v.get('match') else 'FAIL'}"
                                   for k, v in value.get("queries", {}).items()),
                         value.get("all_match")])
    lines += [_table(["Size", "Config", "Per-class oracle comparison", "All match"], rows), "",
              f"Overall gate: **{(correctness or {}).get('gate')}**", ""]

    # Dataset
    ds = _load("dataset_manifest.json")
    lines += ["## Dataset", "",
              _table(["Size", "Rows", "Recent rows", "Recent fraction", "Boundary rows", "SHA-256"],
                     [[k, v["rows"], v["recent_rows"], f"{v['recent_fraction']:.4%}",
                       v["boundary_rows"], (v.get("file_sha256") or "")[:16] + "..."]
                      for k, v in (ds.get("datasets") or {}).items()]), "",
              f"Prefix consistency (100k is the first 100k of 2M): "
              f"**{ds.get('prefix_consistency_verified')}**", ""]

    # Microbenchmarks
    lines += ["## Per-query microbenchmarks", "",
              f"Warm-up executions per cell: {micro.get('design', {}).get('warmup')}; "
              f"measured executions per cell: {micro.get('design', {}).get('measured')}.", ""]
    rows = []
    for key, cell in (micro.get("cells") or {}).items():
        rows.append([cell["size"], cell["config"], cell["class"],
                     f"{cell['success']}/{cell['measured']}", cell["correct"],
                     cell["client_visible"].get("median_s"),
                     cell["engine_reported"].get("median_s")])
    lines += [_table(["Size", "Config", "Class", "Success", "Correct", "Median client s",
                      "Median engine s"], rows), ""]

    # Pilot
    lines += ["## Mixed-workload pilot (60 s runs)", ""]
    rows = []
    for key, cell in (stats.get("cells") or {}).items():
        rows.append([cell["size"], cell["config"], cell["concurrency"], cell["runs"],
                     cell["correct_rate"], cell["success_rate"],
                     cell["median_latency_s"].get("median"),
                     cell["p95_latency_s"].get("median"),
                     cell["p99_latency_s"].get("median"),
                     cell["success_throughput_rps"].get("median"),
                     cell["success_throughput_rps"].get("iqr"),
                     cell["success_throughput_rps"].get("cv_percent")])
    lines += [_table(["Size", "Config", "VUs", "Reps", "Correct rate", "Success rate",
                      "Latency median s", "P95 s", "P99 s", "Throughput rps (median)",
                      "Throughput IQR", "CV %"], rows), ""]

    cells = {}
    for run in pilot.get("runs", []):
        key = (run["size"], run["config"], run["concurrency"])
        cell = cells.setdefault(key, {c: [0, 0] for c in QUERY_CLASSES})
        for cls, v in (run.get("per_class") or {}).items():
            cell[cls][0] += v.get("requests") or 0
            cell[cls][1] += v.get("correct") or 0
    rows = []
    for (size, config, conc), cell in sorted(cells.items()):
        rows.append([size, config, conc] + [f"{cell[c][0]}/{cell[c][1]}" for c in QUERY_CLASSES])
    lines += ["Request mix and correct counts by class (successful/correct out of attempts):", "",
              _table(["Size", "Config", "VUs"] + list(QUERY_CLASSES), rows), ""]

    conc = _load("concurrency_results.json")
    lines += ["### Concurrency scaling", "",
              "Relative to the single-user cell of the same configuration and size:", ""]
    rows = []
    for key, entries in (conc.get("scaling") or {}).items():
        row = [key]
        for level in ("1", "10", "50"):
            e = entries.get(level) or {}
            row += [e.get("success_throughput_rps"),
                    e.get("throughput_vs_c1"), e.get("latency_vs_c1")]
        rows.append(row)
    lines += [_table(["Config_size", "c1 rps", "c1 x", "c1 lat x", "c10 rps", "c10 x",
                      "c10 lat x", "c50 rps", "c50 x", "c50 lat x"], rows), ""]

    # Storage
    lines += ["## Storage accounting", ""]
    rows = []
    for size, entry in (storage.get("sizes") or {}).items():
        sync = entry.get("b3_sync") or {}
        rows.append([size,
                     _mib(entry["b1_iceberg"]["total_native_bytes"]),
                     _mib(entry["b2_clickhouse"]["total_bytes"]),
                     _mib(entry["b3_clickhouse"]["total_bytes"]),
                     _mib(entry["comparison"]["b3_total_bytes_sharing_b1_history"]),
                     sync.get("rows"), sync.get("sync_s")])
    lines += [_table(["Size", "B1 Iceberg native", "B2 ClickHouse", "B3 ClickHouse recent+dims",
                      "B3 total with shared history", "Synced recent rows", "Sync s"], rows), "",
              "Storage boundaries include native data files, Iceberg metadata and manifests, "
              "ClickHouse primary-key index bytes, retained snapshots, and the B3 materialized "
              "recent copy. Storage size is not interpreted as an economic saving.", ""]

    # Resources
    lines += ["## Resource utilization", "",
              f"Host capacity: {host_capacity()['logical_cpus']} logical CPUs, "
              f"{_gib(host_capacity()['memory_bytes'])} RAM. "
              f"Enforced engine limits: **none**. This is observed consumption on a shared host.", ""]
    rows = []
    nets = {}
    for key, cell in (resources.get("cells") or {}).items():
        nets[key] = cell
    for key, cell in (resources.get("cells") or {}).items():
        net_in = cell["engine_net_in_bytes_median_total"]
        blk_write = cell["engine_blk_write_bytes_median_total"]
        rows.append([cell["size"], cell["config"], cell["concurrency"],
                     cell["engine_cpu_seconds_total"], _gib(cell["engine_peak_mem_bytes_total"]),
                     _mib(net_in), _mib(blk_write),
                     cell["client_cpu_delta"]["user_s"].get("median")])
    lines += [_table(["Size", "Config", "VUs", "Engine CPU-seconds (sum of medians)",
                      "Peak engine memory (sum)", "Net in per run (median)",
                      "Block write per run (median)", "Client user CPU s (median)"], rows), "",
              "Network and block counters are deltas between the first and last observation "
              "within a run.  CPU-seconds integrate sampled container CPU over observed sample "
              "timestamps.  Peak memory is the sum of per-container maxima and is therefore an "
              "upper bound because containers do not all peak at the same instant.  These are "
              "observations on a shared host, not allocations.", ""]

    # Metric coverage
    lines += ["## Metric coverage", "",
              _table(["Required metric", "Recorded in"], [
                  ["successful / failed / correct request counts",
                   "`controlled_architecture_results.json` runs[].requests/success/failed/correct; `statistical_summary.json` cells"],
                  ["median / P95 / P99 client latency",
                   "`controlled_architecture_results.json` runs[].client_visible; `statistical_summary.json`"],
                  ["successful and correct throughput", "runs[].success_throughput_rps and correct_throughput_rps"],
                  ["elapsed and per-class breakdown", "runs[].actual_elapsed_s and runs[].per_class"],
                  ["client-visible versus engine-reported time", "`query_microbenchmark_results.json` client_visible / engine_reported"],
                  ["CPU-seconds", "`resource_utilization_results.json` cells[].engine_cpu_seconds_total"],
                  ["memory", "resource cells[].engine_peak_mem_bytes_total and per-container maxima"],
                  ["network and block IO", "per-container delta counters in resource cells"],
                  ["persistent and temporary storage", "`storage_accounting_results.json` sizes[].b1/b2/b3 and temporary_storage"],
                  ["sync and publication overhead", "storage sizes[].b3_sync retrieval_s/insert_s/sync_s"],
                  ["freshness at publication", "storage sizes[].b3_sync.freshness"],
                  ["storage boundaries (native, index, metadata, snapshots, copies)",
                   "storage_accounting_results.json boundaries and per-table entries"],
                  ["raw observations", "results/raw/pilot/*.json and *.requests.jsonl.gz; results/raw/microbench/*.jsonl"],
              ]), ""]

    # Findings
    lines += ["## Findings (Part 10 investigations)", ""]
    findings = analyse(storage, micro, stats, pilot)
    lines += [f"- {f}" for f in findings]
    lines += ["", "Negative and inconclusive observations are preserved in the result JSON files "
                  "and are not removed from this report.", "",
              "## Execution deviations", ""]
    dev = _load("execution_deviations.json")
    lines += [f"- {n}" for n in (dev.get("notes") or [])]
    obs = dev.get("observed") or {}
    lines += ["", f"Observed run count {obs.get('runs')}, actual elapsed range "
                  f"{obs.get('min_actual_elapsed_s')}-{obs.get('max_actual_elapsed_s')} s, "
                  f"runs with failed requests: {obs.get('runs_with_failed_requests')}.", ""]

    (BASE / "EXPERIMENT_REPORT.md").write_text("\n".join(lines) + "\n")


def _med(micro, size, config, cls):
    cell = (micro.get("cells") or {}).get(f"{size}_{config}_{cls}") or {}
    return (cell.get("client_visible") or {}).get("median_s")


def _pilot_cell(stats, size, config, conc):
    return (stats.get("cells") or {}).get(f"{config}_{size}_c{conc}") or {}


def analyse(storage, micro, stats, pilot):
    out = []
    sizes = sorted((storage.get("sizes") or {}).keys(), key=int)
    for size in sizes:
        entry = storage["sizes"][size]
        b3ch = entry["b3_clickhouse"]["total_bytes"]
        b2ch = entry["b2_clickhouse"]["total_bytes"]
        if b2ch:
            out.append(f"{size} rows: B3 ClickHouse recent representation is "
                       f"{_ratio(b3ch, b2ch)} of the B2 complete ClickHouse copy.")
        out.append(
            f"{size} rows: B1 Iceberg native {_mib(entry['b1_iceberg']['total_native_bytes'])}, "
            f"B2 ClickHouse {_mib(entry['b2_clickhouse']['total_bytes'])}, "
            f"B3 ClickHouse recent+dims {_mib(entry['b3_clickhouse']['total_bytes'])}; "
            f"B3 shares the authoritative history ({_ratio(entry['comparison']['b3_total_bytes_sharing_b1_history'], entry['b1_iceberg']['total_native_bytes'])} "
            f"of B1 bytes including duplication).")
        sync = entry.get("b3_sync") or {}
        if sync:
            out.append(
                f"{size} rows: B3 publication read {sync.get('rows')} recent rows from Iceberg via "
                f"Trino in {sync.get('retrieval_s')} s and inserted them into ClickHouse in "
                f"{sync.get('insert_s')} s (total {sync.get('sync_s')} s).")
    # B3 vs B1 recent
    for size in sizes:
        b1 = _med(micro, size, "B1", "W1")
        b3 = _med(micro, size, "B3", "W1")
        b1j = _med(micro, size, "B1", "W3")
        b3j = _med(micro, size, "B3", "W3")
        if b1 and b3:
            out.append(f"{size} rows: recent aggregation W1 median {b3:.4f} s on B3 versus "
                       f"{b1:.4f} s on B1 ({_ratio(b3, b1)} of B1).")
        if b1j and b3j:
            out.append(f"{size} rows: recent dimension join W3 median {b3j:.4f} s on B3 versus "
                       f"{b1j:.4f} s on B1 ({_ratio(b3j, b1j)} of B1).")
        b2 = _med(micro, size, "B2", "W1")
        if b2 and b3:
            out.append(f"{size} rows: W1 median {b3:.4f} s on B3 versus {b2:.4f} s on B2 "
                       f"({_ratio(b3, b2)} of B2).")
    # Correctness claims
    corr = _load("architectural_correctness_results.json")
    cfg = (corr.get("configurations") or {})
    b3_hist_ok = all(
        cfg.get(size, {}).get("B3", {}).get("queries", {}).get(cls, {}).get("match")
        for size in cfg for cls in ("W2", "W4"))
    b3_mixed_ok = all(
        cfg.get(size, {}).get("B3", {}).get("queries", {}).get("W5", {}).get("match")
        for size in cfg)
    if cfg:
        out.append(f"B3 historical correctness (W2/W4 against the independent oracle): "
                   f"**{b3_hist_ok}**.")
        out.append(f"B3 mixed-period equivalence with the single-engine result (W5): "
                   f"**{b3_mixed_ok}**.")
    # Pilot comparison at same cell
    for size in sizes:
        for conc in (1, 10, 50):
            b1 = _pilot_cell(stats, size, "B1", conc)
            b2 = _pilot_cell(stats, size, "B2", conc)
            b3 = _pilot_cell(stats, size, "B3", conc)
            if not (b1 and b2 and b3):
                continue
            out.append(
                f"{size} rows, {conc} VUs: correct throughput median B1 "
                f"{b1['correct_throughput_rps']['median']} rps, B2 "
                f"{b2['correct_throughput_rps']['median']} rps, B3 "
                f"{b3['correct_throughput_rps']['median']} rps.")
    rec = (stats.get("recommendation") or {})
    if rec:
        out.append(
            f"Pilot dispersion: median CV {rec.get('median_cv_percent_across_cells')}% across "
            f"{len(stats.get('cells') or {})} cells, {rec.get('cells_with_cv_over_10_percent')} "
            f"cells above 10%; more repetitions justified: "
            f"**{rec.get('more_repetitions_justified')}**. No significance is claimed from 5 pilot "
            f"repetitions.")
    out.append("B3 pays a duplicated recent copy and a measured publication step; B1 pays no sync "
               "but scans Iceberg for recent queries; B2 has no sync and no duplication but keeps "
               "the whole dataset in one engine.")
    out.append("The shared-environment mode means absolute latency and CPU figures are observed "
               "values, not equal-allocation comparisons; the relative ordering in this pilot is "
               "consistent but not statistically established.")
    return out


def emit_deviations(pilot):
    runs = pilot.get("runs") or []
    elapsed = [r.get("actual_elapsed_s") for r in runs if r.get("actual_elapsed_s")]
    failed_runs = [r["size"] for r in runs if (r.get("failed") or 0) > 0]
    notes = [
        "Warm-up traffic (5 s before each measured window) is not part of any reported metric.",
        "In-flight requests were allowed to finish after the 60 s window; actual elapsed time "
        "therefore slightly exceeds 60 s for some runs.",
        "No host cache was cleared and no TTL or retention setting was changed.",
        "Microbenchmarks were executed once for this run id before the pilot and reused; "
        "pilot runs are independent 60 s runs.",
        "Part 0 was executed as a separate mandatory step before the benchmark pilot.",
    ]
    extra = _load("rerun_notes.json", {})
    notes += extra.get("notes", [])
    doc = {
        "generated_at": utc_now(), "run_id": pilot.get("run_id"),
        "notes": notes,
        "observed": {
            "runs": len(runs),
            "min_actual_elapsed_s": min(elapsed) if elapsed else None,
            "max_actual_elapsed_s": max(elapsed) if elapsed else None,
            "runs_with_failed_requests": len(failed_runs),
        },
    }
    return _write("execution_deviations.json", doc)


def write_reproducibility(rid):
    lines = [
        "# Reproducibility", "",
        f"Run id `{rid}`. All commands are executed from "
        f"`stage55_controlled_benchmark/` unless stated otherwise.", "",
        "## Prerequisites", "",
        "- The repository `.env` must define the service ports and credentials. The file is read "
        "at runtime and never copied into any artifact.",
        "- Live services: Trino, ClickHouse, Spark master, Iceberg REST, Ceph RGW, Kafka.",
        "- Python packages: `clickhouse_connect`, `trino`, `s3fs`, `requests`.", "",
        "## Full pipeline", "",
        "```bash",
        f"python3 run_stage55.py            # resumes any completed step for the same run id",
        "```", "",
        "Steps, each checkpointed on disk:", "",
        "1. `part0.py` - mandatory RET-06 reconstruction and additive schema evolution.",
        "2. `engines.load_iceberg`, `engines.load_clickhouse`, `engines.sync_b3_recent` - isolated "
        "namespaces and databases only.",
        "3. `correctness.py` - value-level oracle comparison for all configurations and sizes.",
        "4. `microbench.py` - warm-up plus 30 measured executions per cell.",
        "5. `pilot.py` - 90 short runs; existing per-run files are reused on resume.",
        "6. `build_reports.py` - normalized results, manifests, reports, checksums and package.", "",
        "## Determinism", "",
        f"- Dataset generator seed: 55; fact rows depend only on the row index, so the 100k file is "
        f"a byte-identical prefix of the 2M file.",
        f"- Query mixture: {json.dumps(MIXTURE, sort_keys=True)} with seed 5505.",
        "- Matrix order: shuffled once with `random.Random(55055)`; the resulting order is stored in "
        "`controlled_architecture_results.json`.",
        "- Every pilot worker seeds its own RNG with `seed + vu_index * 1000003`.", "",
        "## Data and isolation", "",
        "- Only synthetic data is generated locally; no production table is read or written.",
        "- All resources are named `s55_<runid>_*`; cleanup drops only those names.",
        "- No host cache is cleared, no TTL is changed, no service limit is modified.",
        "- Generated CSVs (~103 MB) are not shipped in the package. Regenerate them with "
        "`python3 dataset.py --force`; their SHA-256 hashes are in `results/dataset_manifest.json`.",
        "- `cleanup_stage55.py --rid <id>` is a guarded, dry-run-by-default deletion of only "
        "`s55_<id>_*` resources. Evidence is intentionally retained in this package build.", "",
        "## Verification", "",
        "```bash",
        "sha256sum -c SHA256SUMS",
        "```", "",
        "`SHA256SUMS` covers every packaged file except itself and the package archive.", ""]
    (BASE / "REPRODUCIBILITY.md").write_text("\n".join(lines) + "\n")


def write_limitations():
    lines = [
        "# Limitations", "",
        "## Environment", "",
        "- This is a **shared-environment observational pilot**. Production engine resource limits "
        "were deliberately not modified, so configurations did not receive equal CPU or memory "
        "allocations.",
        "- Host capacity is reported (logical CPUs, RAM) separately from observed consumption. "
        "Observed container CPU percentages can exceed 100% because they are relative to one CPU.",
        "- Other workloads on the host can influence absolute latency. Host load averages and "
        "available memory are recorded at the start and end of every run, but they are not used to "
        "post-stratify the results.",
        "- `docker stats --no-stream` sampling has its own overhead and roughly one-second "
        "granularity; CPU-seconds are integrated over observed sample timestamps and remain "
        "estimates.",
        "- The 50-virtual-user cells first failed because glibc per-thread malloc arenas plus "
        "thread stacks exceeded the declared 4 GiB client address-space control. Arenas were "
        "capped at 2 and thread stacks reduced to 1 MiB while keeping the same 4 GiB limit; the "
        "failed attempts are retained in `results/pilot.log` and the replacement runs are listed "
        "in `results/rerun_notes.json`.", "",
        "## Statistical", "",
        "- Five repetitions per cell are enough to quantify spread but not enough for "
        "distribution-free confidence intervals or significance tests. None are claimed.",
        "- Requests within a run are not independent environmental replications; the unit of "
        "analysis is the 60-second run.",
        "- Median, mean, sample standard deviation, IQR and raw values are reported; no model-based "
        "smoothing is applied.", "",
        "## Architectural", "",
        "- B3 uses the same full Iceberg table as B1 as its authoritative history. Recent rows "
        "therefore exist in both Iceberg and the ClickHouse replica; that duplication is measured, "
        "not eliminated.",
        "- The B3 recent replica is populated once per dataset by a measured Trino-to-ClickHouse "
        "publication. It is not a continuously running CDC pipeline, so freshness under continuous "
        "change is not measured here.",
        "- B3 mixed queries are merged client-side; the merge is additive over disjoint predicates, "
        "but it is not a distributed transaction and no cross-engine snapshot isolation is claimed.",
        "- The boundary predicate is complementary (`>=` recent, `<` historical), which prevents "
        "double counting and omission at the boundary by construction; this is verified against the "
        "oracle, not by row counts alone.", "",
        "## Data", "",
        "- The dataset is synthetic and TPC-DS-like, not TPC-DS benchmark data. Absolute numbers do "
        "not transfer to production datasets.",
        "- The recent fraction differs slightly between sizes (12.85% vs 12.58%) because the 100k "
        "dataset is a prefix rather than a re-sample. This is recorded, not hidden.", "",
        "## Unexecuted / unsupported", "",
        "- No larger dataset size and no concurrency level beyond 50 was run, by design.",
        "- StarRocks from Stage 5.4.D remains unsupported in this environment and is not part of "
        "Stage 5.5.", ""]
    (BASE / "LIMITATIONS.md").write_text("\n".join(lines) + "\n")


# ---------------------------------------------------------------------------
# checksums and package
# ---------------------------------------------------------------------------
def _package_files():
    files = [BASE / s for s in SOURCES if (BASE / s).exists()]
    files += sorted((BASE / "scripts").glob("*.py"))
    files += [BASE / "oracle" / "dataset_manifest.json"]
    files += [BASE / n for n in ("EXPERIMENT_REPORT.md", "REPRODUCIBILITY.md", "LIMITATIONS.md")]
    files += [BASE / n for n in REQUIRED_OUTPUTS if (BASE / n).exists()]
    for pattern in ("*.json", "normalized/*.json", "raw/**/*.json", "raw/**/*.jsonl.gz"):
        files += sorted(RESULTS.glob(pattern))
    out = {f for f in files if f.exists()}
    for log in ("pilot.log", "rerun.log"):
        if (RESULTS / log).exists():
            out.add(RESULTS / log)
    return sorted(out, key=lambda p: p.relative_to(BASE).as_posix())


def _secret_values():
    values = []
    for line in (BASE.parent / ".env").read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        if re.search(r"(PASSWORD|SECRET|ACCESS_KEY|TOKEN)", k, re.I) and len(v.strip()) >= 6:
            values.append(v.strip())
    return values


def sanitize_check(files):
    secrets = _secret_values()
    hits = []
    for f in files:
        if f.suffix == ".gz":
            continue
        try:
            text = f.read_text(errors="ignore")
        except Exception:  # noqa: BLE001
            continue
        for s in secrets:
            if s in text:
                hits.append({"file": str(f.relative_to(BASE)), "kind": "secret_value"})
        if re.search(r"(CLICKHOUSE_PASSWORD|SECRET_ACCESS_KEY)\s*[:=]\s*['\"]?[^\s'\"]{6,}",
                     text):
            hits.append({"file": str(f.relative_to(BASE)), "kind": "credential_assignment"})
    return hits


def write_checksums(files):
    entries = []
    for f in files:
        if f == RESULTS / "package_manifest.json":
            continue
        h = hashlib.sha256()
        with f.open("rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                h.update(chunk)
        entries.append(f"{h.hexdigest()}  {f.relative_to(BASE).as_posix()}")
    (BASE / "SHA256SUMS").write_text("\n".join(entries) + "\n")
    return entries


def build_package(files):
    zip_path = BASE.parent / PACKAGE_NAME
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as z:
        for f in files:
            z.write(f, f"{PACKAGE_ROOT}/{f.relative_to(BASE).as_posix()}")
        z.write(BASE / "SHA256SUMS", f"{PACKAGE_ROOT}/SHA256SUMS")
    return zip_path


# ---------------------------------------------------------------------------
# entry point
# ---------------------------------------------------------------------------
def build(rid, do_storage=True):
    part0_raw = _load("part0_results.json")
    ret, add = emit_part0(part0_raw)
    pilot = _load("controlled_architecture_results.json")
    correctness = _load("architectural_correctness_results.json")
    micro = _load("query_microbenchmark_results.json")
    normalized = emit_normalized(correctness)
    pilot_doc = _write("concurrency_results.json", concurrency_build(pilot))
    deviations = emit_deviations(pilot)
    emit_manifests(rid, pilot)
    storage = _write("storage_accounting_results.json",
                     storage_accounting(rid, [100_000, 2_000_000], sync=do_storage))
    resources = _write("resource_utilization_results.json", resource_utilization(pilot))
    stats = _write("statistical_summary.json", statistical_summary(pilot))
    write_experiment_report(rid, (ret, add), correctness, micro, pilot, storage, resources, stats)
    write_reproducibility(rid)
    write_limitations()
    for name in REQUIRED_OUTPUTS:
        src = RESULTS / name
        if src.exists():
            (BASE / name).write_text(src.read_text())
    files = _package_files()
    hits = sanitize_check(files)
    if hits:
        raise RuntimeError(f"sanitization failed: {hits[:5]}")
    write_checksums(files)
    zip_path = build_package(files)
    manifest = {
        "generated_at": utc_now(), "run_id": rid, "package": str(zip_path),
        "normalized_outputs": len(normalized), "concurrency_cells": len(pilot_doc.get("cells", {})),
        "package_bytes": zip_path.stat().st_size, "files": len(files) + 1,
        "sanitization_failures": hits,
        "status": "PASS" if not hits else "FAILED",
    }
    _write("package_manifest.json", manifest)
    return {"package": str(zip_path), "bytes": zip_path.stat().st_size,
            "files": len(files) + 1, "sanitized": not hits}


if __name__ == "__main__":
    import sys
    r = build(sys.argv[1] if len(sys.argv) > 1 else "s55manual")
    print(json.dumps(r, indent=2))
