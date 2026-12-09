"""SM-08: StarRocks external Iceberg catalog access, where supported.

The deployed StarRocks FE is inspected read-only. Creating an external catalog
would modify a production service configuration, so it is deliberately not done;
absence is reported as unsupported with evidence.
"""
import time

from config import docker_exec, monotonic_s
from . import result, guard

FE = "lakehouse-starrocks-fe"


def run(ns, expected_valid_count):
    t0 = time.perf_counter_ns()
    def _run():
        out = docker_exec(FE, "mysql", "-h", "127.0.0.1", "-P", "9030", "-uroot",
                          "-e", "SHOW CATALOGS", timeout=60)
        if out["returncode"] != 0:
            raise RuntimeError(f"SHOW CATALOGS failed: {out['stderr'][-400:]}")
        lines = [ln.strip() for ln in out["stdout"].splitlines() if ln.strip()]
        rows = []
        for ln in lines:
            if ln.lower().startswith("catalog"):
                continue
            parts = ln.split("\t")
            if len(parts) >= 2:
                rows.append({"catalog": parts[0].strip(), "type": parts[1].strip()})
        iceberg = [r for r in rows if "iceberg" in r["type"].lower() or "iceberg" in r["catalog"].lower()]
        if not iceberg:
            return result("SM-08", "unsupported", {
                "service": "starrocks",
                "operation": "read-only SHOW CATALOGS; external Iceberg catalog access attempted only if registered",
                "catalogs_observed": rows, "iceberg_catalogs": [],
                "reason": "No Iceberg external catalog is registered in the deployed StarRocks FE.",
                "action_taken": "No catalog was created; production FE configuration was not modified.",
            }, error=None, t0=t0)
        cat = iceberg[0]["catalog"]
        q = docker_exec(FE, "mysql", "-h", "127.0.0.1", "-P", "9030", "-uroot",
                        "-e", f"SELECT count(*) FROM {cat}.{ns}.events", timeout=90)
        count = None
        if q["returncode"] == 0:
            for ln in q["stdout"].splitlines():
                if ln.strip().isdigit():
                    count = int(ln.strip())
        ok = count == expected_valid_count
        return result("SM-08", "passed" if ok else "failed", {
            "service": "starrocks", "operation": "SELECT count(*) via external Iceberg catalog",
            "catalog": cat, "retrieved_count": count, "expected_count": expected_valid_count,
            "catalogs_observed": rows,
        }, error=None if ok else f"count={count} expected={expected_valid_count}", t0=t0)
    return guard("SM-08", _run, t0)
