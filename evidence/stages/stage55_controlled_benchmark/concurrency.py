"""Concurrency-focused view of the pilot matrix.

Thin, normalized projection over results/controlled_architecture_results.json:
per-session scaling, saturation and error behaviour.  No new measurements.
"""
import json

from config import BASE, utc_now

RESULTS = BASE / "results"


def _median(values):
    if not values:
        return None
    s = sorted(values)
    n = len(s)
    return s[n // 2] if n % 2 else (s[n // 2 - 1] + s[n // 2]) / 2.0


def _pick(runs, field, sub=None):
    out = []
    for r in runs:
        v = r.get(field)
        if sub and isinstance(v, dict):
            v = v.get(sub)
        if v is not None:
            out.append(v)
    return out


def build(pilot):
    runs = pilot.get("runs", [])
    cells = {}
    for r in runs:
        key = (r["size"], r["config"], r["concurrency"])
        cells.setdefault(key, []).append(r)
    doc = {
        "generated_at": utc_now(),
        "run_id": pilot.get("run_id"),
        "environment_mode": pilot.get("environment_mode"),
        "unit": "one 60 s mixed-workload run",
        "note": ("concurrency here is the number of client virtual users issuing mixed queries; "
                 "it is not an engine queue configuration and no engine limit was changed"),
        "cells": {},
        "scaling": {},
    }
    for (size, config, conc), rs in sorted(cells.items()):
        requests = sum(r.get("requests") or 0 for r in rs)
        success = sum(r.get("success") or 0 for r in rs)
        correct = sum(r.get("correct") or 0 for r in rs)
        failed = sum(r.get("failed") or 0 for r in rs)
        key = f"{config}_{size}_c{conc}"
        doc["cells"][key] = {
            "size": size, "config": config, "concurrency": conc, "runs": len(rs),
            "requests": requests, "success": success, "failed": failed, "correct": correct,
            "success_rate": round(success / requests, 6) if requests else None,
            "correct_rate": round(correct / requests, 6) if requests else None,
            "median_latency_s": _median(_pick(rs, "client_visible", "median_s")),
            "p95_latency_s": _median(_pick(rs, "client_visible", "p95_s")),
            "p99_latency_s": _median(_pick(rs, "client_visible", "p99_s")),
            "success_throughput_rps": _median(_pick(rs, "success_throughput_rps")),
            "correct_throughput_rps": _median(_pick(rs, "correct_throughput_rps")),
            "actual_elapsed_s": _median(_pick(rs, "actual_elapsed_s")),
            "per_run_success_throughput_rps": _pick(rs, "success_throughput_rps"),
            "per_run_median_latency_s": _pick(rs, "client_visible", "median_s"),
        }
    for (size, config), _ in sorted({(k[0], k[1]): None for k in cells}.items()):
        base = doc["cells"].get(f"{config}_{size}_c1") or {}
        entries = {}
        for conc in (1, 10, 50):
            cell = doc["cells"].get(f"{config}_{size}_c{conc}")
            if not cell:
                continue
            entries[str(conc)] = {
                "success_throughput_rps": cell["success_throughput_rps"],
                "median_latency_s": cell["median_latency_s"],
                "throughput_vs_c1": (round(cell["success_throughput_rps"] /
                                           base["success_throughput_rps"], 4)
                                     if base.get("success_throughput_rps") else None),
                "latency_vs_c1": (round(cell["median_latency_s"] / base["median_latency_s"], 4)
                                  if base.get("median_latency_s") else None),
                "correct_rate": cell["correct_rate"],
                "failed": cell["failed"],
            }
        doc["scaling"][f"{config}_{size}"] = entries
    out = RESULTS / "concurrency_results.json"
    out.write_text(json.dumps(doc, indent=2, default=str) + "\n")
    return doc


if __name__ == "__main__":
    p = json.loads((RESULTS / "controlled_architecture_results.json").read_text())
    d = build(p)
    for k, v in d["cells"].items():
        print(k, v["success_throughput_rps"], v["median_latency_s"], v["correct_rate"])
