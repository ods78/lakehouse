"""SM-07: real Trino read access to the committed Iceberg table."""
import time

from trino.dbapi import connect

from config import host_port, monotonic_s
from . import result, guard

PORT = host_port("TRINO_HOST_PORT")


def run(ns, expected_valid_count):
    t0 = time.perf_counter_ns()
    def _run():
        conn = connect(host="127.0.0.1", port=PORT, user="lakehouse-dq", catalog="lakehouse")
        cur = conn.cursor()
        cur.execute(f'SELECT count(*) AS c FROM lakehouse.{ns}.events')
        count = cur.fetchone()[0]
        cur.execute(f"SELECT event_id, customer_id, amount_cents FROM lakehouse.{ns}.events ORDER BY event_id LIMIT 5")
        sample = cur.fetchall()
        cur.execute(f'SELECT snapshot_id FROM lakehouse.{ns}."events$snapshots"')
        snapshots = cur.fetchall()
        ok = count == expected_valid_count and len(snapshots) >= 1
        return result("SM-07", "passed" if ok else "failed", {
            "service": "trino", "operation": "SELECT count/rows/snapshots through the Iceberg REST catalog",
            "trino_user": "lakehouse-dq", "catalog": "lakehouse",
            "table": f"lakehouse.{ns}.events",
            "retrieved_count": count, "expected_count": expected_valid_count,
            "snapshot_count_visible_in_trino": len(snapshots),
            "sample_rows": sample[:5],
        }, error=None if ok else f"count={count} expected={expected_valid_count} snapshots={len(snapshots)}", t0=t0)
    return guard("SM-07", _run, t0)
