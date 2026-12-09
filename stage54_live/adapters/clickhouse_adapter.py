"""SM-06: real ClickHouse insertion and independent retrieval."""
import time

import clickhouse_connect

from config import ENV, host_port, monotonic_s, sql_ident
from . import result, guard

PORT = host_port("CLICKHOUSE_HTTP_HOST_PORT")


def client():
    return clickhouse_connect.get_client(
        host="127.0.0.1", port=PORT,
        username=ENV["CLICKHOUSE_USER"], password=ENV["CLICKHOUSE_PASSWORD"])


def run(rid, valid_cases):
    t0 = time.perf_counter_ns()
    def _run():
        db = sql_ident("stage54a_" + rid)
        ch = client()
        ch.command(f"CREATE DATABASE IF NOT EXISTS {db}")
        ch.command(f"""CREATE TABLE IF NOT EXISTS {db}.events (
            event_id String, customer_id Int64, amount_cents Int64, inserted_at DateTime
        ) ENGINE = MergeTree ORDER BY event_id""")
        rows = [(c["event_id"], int(c["payload"]["customer_id"]),
                 int(c["payload"]["amount_cents"])) for c in valid_cases]
        ch.insert(f"{db}.events", rows, column_names=["event_id", "customer_id", "amount_cents"])
        got = ch.query(f"SELECT event_id, customer_id, amount_cents FROM {db}.events ORDER BY event_id").result_rows
        expected = sorted((r[0], r[1], r[2]) for r in rows)
        ok = got == expected and len(got) == len(rows)
        ch.command(f"DROP DATABASE {db}")  # isolated namespace cleanup
        return result("SM-06", "passed" if ok else "failed", {
            "service": "clickhouse", "operation": "CREATE DATABASE/TABLE + insert + independent SELECT + drop isolated DB",
            "database": db, "table": f"{db}.events", "inserted_rows": len(rows),
            "retrieved_rows": len(got), "rows_match": got == expected,
            "sample_retrieved": got[:3],
        }, error=None if ok else f"inserted={len(rows)} retrieved={len(got)} match={got == expected}", t0=t0)
    return guard("SM-06", _run, t0)
