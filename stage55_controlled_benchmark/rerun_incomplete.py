"""Re-execute pilot cells whose raw run file is stale or incomplete.

A run is re-executed when it did not cover the planned 60 s window, when it used
an earlier sampler version that lacked integrated CPU/delta-counter fields, or
when every request in it failed.  Re-execution uses the same seeded mixture and
replaces the run file; the reason is recorded in results/rerun_notes.json.
"""
import argparse
import json
from pathlib import Path

from config import BASE, RUN_SECONDS, utc_now

RAW = BASE / "results" / "raw" / "pilot"
RESULTS = BASE / "results"
FIELDS = ("requests", "success", "correct", "actual_elapsed_s")


def stale_reasons(summary):
    reasons = []
    if not all(k in summary for k in FIELDS):
        reasons.append("missing_fields")
    if abs(float(summary.get("planned_duration_s") or 0) - RUN_SECONDS) > 0.01:
        reasons.append("not_60s_plan")
    if (summary.get("requests") or 0) == 0:
        reasons.append("no_requests")
    containers = ((summary.get("resources") or {}).get("containers") or {})
    if not containers:
        reasons.append("no_resource_samples")
    elif not all("cpu_seconds_integrated" in c for c in containers.values()):
        reasons.append("stale_sampler_no_integrated_cpu")
    return reasons


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rid", required=True)
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()
    from pilot import specs
    rerun = {}
    expected = {row["key"]: row for row in specs()}
    present = set()
    for path in sorted(RAW.glob(f"{args.rid}_*.json")):
        present.add(path.name[len(args.rid) + 1:-5])
        summary = json.loads(path.read_text())
        reasons = stale_reasons(summary)
        if reasons:
            key = path.name[len(args.rid) + 1:-5]
            rerun[key] = reasons
    for key in sorted(set(expected) - present):
        rerun[key] = ["missing_run_file"]
    print(json.dumps({"rid": args.rid, "stale": rerun, "dry_run": args.dry_run}, indent=2))
    if args.dry_run or not rerun:
        return
    for key in rerun:
        for suffix in (".json", ".requests.jsonl.gz"):
            p = RAW / f"{args.rid}_{key}{suffix}"
            if p.exists():
                p.unlink()
    from pilot import run as pilot_run
    pilot_run(args.rid, only=set(rerun))
    notes = {
        "generated_at": utc_now(),
        "rerun_keys": sorted(rerun),
        "reasons": rerun,
        "notes": [
            f"{len(rerun)} pilot cells were re-executed because their first raw file was stale "
            f"or incomplete; only the re-executed 60 s observations are retained.",
            "Reasons: the resource sampler was corrected to integrate CPU over actual sample "
            "timestamps and to report network/block counters as per-run deltas; runs produced "
            "before that correction were replaced with identical seeded workloads.",
        ],
    }
    (RESULTS / "rerun_notes.json").write_text(json.dumps(notes, indent=2) + "\n")


if __name__ == "__main__":
    main()
