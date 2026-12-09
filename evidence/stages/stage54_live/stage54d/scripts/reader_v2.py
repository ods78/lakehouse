"""Complete-state reader scoring for Stage 5.4.D (separate process, real SQL)."""
import argparse
import json
import sys
import time
from collections import Counter
from pathlib import Path

import clickhouse_connect
from trino.dbapi import connect

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from config import ENV  # noqa: E402

ap = argparse.ArgumentParser()
ap.add_argument("--ns", required=True)
ap.add_argument("--db", required=True)
ap.add_argument("--expected", required=True)
ap.add_argument("--duration", type=float, default=8.0)
ap.add_argument("--out", required=True)
a = ap.parse_args()
expected = json.loads(Path(a.expected).read_text())
expected_state = Counter(tuple(x) for x in expected["state"])
expected_mult = Counter(r[0] for r in expected["state"])
t0 = time.perf_counter()
obs = []
while time.perf_counter() - t0 < a.duration:
    row = {"t_s": round(time.perf_counter() - t0, 3), "reader_identity": "lakehouse-dq"}
    try:
        cur = connect(host="127.0.0.1", port=int(ENV["TRINO_HOST_PORT"]), user="lakehouse-dq",
                      catalog="lakehouse").cursor()
        cur.execute("SELECT event_id, case_id, customer_id, amount_cents, correction_version, "
                    f"contract_version, publication_generation, source_partition, source_offset FROM lakehouse.{a.ns}.events_published")
        rows = [list(r) for r in cur.fetchall()]
        got = Counter(tuple(r[:7]) for r in rows)
        got_mult = Counter(r[0] for r in rows)
        row.update({"interface": "trino_validated_view", "target": f"lakehouse.{a.ns}.events_published",
                    "rows": rows, "state_match": got == expected_state,
                    "multiplicity_match": got_mult == expected_mult,
                    "missing": list((expected_state - got).elements()),
                    "unexpected": list((got - expected_state).elements()),
                    "generations": sorted({str(r[6]) for r in rows}), "error": None})
    except Exception as exc:
        row.update({"interface": "trino_validated_view", "error": f"{type(exc).__name__}: {exc}",
                    "state_match": False, "multiplicity_match": False, "rows": []})
    try:
        ch = clickhouse_connect.get_client(host="127.0.0.1", port=int(ENV["CLICKHOUSE_HTTP_HOST_PORT"]),
                                           username=ENV["CLICKHOUSE_USER"], password=ENV["CLICKHOUSE_PASSWORD"])
        chrows = [list(r) for r in ch.query(
            f"SELECT event_id, case_id, customer_id, amount_cents, correction_version, contract_version, "
            f"publication_generation, source_partition, source_offset FROM {a.db}.serving_published").result_rows]
        gotch = Counter(tuple(r[:7]) for r in chrows)
        row["clickhouse"] = {"rows": chrows, "state_match": gotch == expected_state,
                             "multiplicity_match": Counter(r[0] for r in chrows) == expected_mult,
                             "generations": sorted({str(r[6]) for r in chrows})}
    except Exception as exc:
        row["clickhouse"] = {"error": f"{type(exc).__name__}: {exc}", "state_match": False}
    obs.append(row)
    time.sleep(0.4)
Path(a.out).write_text(json.dumps({"observations": obs, "completed_s": time.perf_counter() - t0}, indent=2))
