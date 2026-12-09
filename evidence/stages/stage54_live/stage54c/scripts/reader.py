"""Independent reader process: executes real SQL before and during publication."""
import argparse
import json
import sys
import time
from pathlib import Path

import clickhouse_connect
from trino.dbapi import connect

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from config import ENV  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--ns", required=True)
ap.add_argument("--db", required=True)
ap.add_argument("--table", default="serving_published")
ap.add_argument("--allowed", required=True)
ap.add_argument("--expected-gen", required=True)
ap.add_argument("--duration", type=float, default=12.0)
ap.add_argument("--out", required=True)
ap.add_argument("--identity", default="lakehouse-dq")
a = ap.parse_args()
allowed = set(json.loads(a.allowed))
t0 = time.perf_counter()
records = []
while time.perf_counter() - t0 < a.duration:
    ts = time.perf_counter() - t0
    row = {"t_s": round(ts, 3), "reader_identity": a.identity}
    try:
        cur = connect(host="127.0.0.1", port=18430, user=a.identity, catalog="lakehouse").cursor()
        cur.execute("SELECT event_id, customer_id, amount_cents, publication_generation "
                    f"FROM lakehouse.{a.ns}.events ORDER BY event_id")
        rows = [list(r) for r in cur.fetchall()]
        gens = sorted({str(r[3]) for r in rows})
        ids = [r[0] for r in rows]
        row.update({"interface": "trino", "target": f"lakehouse.{a.ns}.events",
                    "generation": gens, "rows": rows, "record_ids": ids,
                    "invalid_exposure": sorted(set(ids) - allowed),
                    "stale_generation": any(g != a.expected_gen for g in gens),
                    "incomplete_generation": len(gens) > 1, "error": None})
    except Exception as exc:
        row.update({"interface": "trino", "target": f"lakehouse.{a.ns}.events",
                    "error": f"{type(exc).__name__}: {exc}", "rows": [], "record_ids": []})
    try:
        ch = clickhouse_connect.get_client(host="127.0.0.1", port=int(ENV["CLICKHOUSE_HTTP_HOST_PORT"]),
                                           username=ENV["CLICKHOUSE_USER"], password=ENV["CLICKHOUSE_PASSWORD"])
        chrows = [list(r) for r in ch.query(
            f"SELECT event_id, customer_id, amount_cents, publication_generation FROM {a.db}.{a.table} ORDER BY event_id").result_rows]
        row["clickhouse"] = {"target": f"{a.db}.{a.table}", "rows": chrows,
                             "invalid_exposure": sorted({r[0] for r in chrows} - allowed),
                             "generation": sorted({str(r[3]) for r in chrows})}
    except Exception as exc:
        row["clickhouse"] = {"error": f"{type(exc).__name__}: {exc}"}
    records.append(row)
    time.sleep(0.4)
with open(a.out, "w", encoding="utf-8") as f:
    json.dump({"reader_identity": a.identity, "started_at": time.time() - a.duration,
               "completed_at": time.time(), "observations": records}, f, indent=2)
