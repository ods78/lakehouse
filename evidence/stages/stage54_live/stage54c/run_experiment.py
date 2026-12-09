"""Stage 5.4.C orchestrator: publication state machine, reconciliation, visibility, retention."""
import json
import subprocess
import sys
import time
import time
from pathlib import Path

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE.parent.parent / "contract_stage53b"))
sys.path.insert(0, str(BASE.parent))
sys.path.insert(0, str(BASE))

from common import sha256_file, write_json, write_jsonl  # noqa: E402
from config import BASE as CFG_BASE, ENV, run_id, ident  # noqa: E402
from adapters import (ceph_recoverable, ch_client, cleanup, digest, kafka_publish,  # noqa: E402
                      spark_commit, trino_read)
from config import utc_now  # noqa: E402
from oracle import expected, write_oracle  # noqa: E402
from publication import publish, recover, reconcile, rows_digest  # noqa: E402
from workloads import dset003_cases, rec_cases, retention_cases  # noqa: E402
from config import docker_exec  # noqa: E402

RESULTS = BASE / "results"
RAW = RESULTS / "raw"
BUCKETS = {}


def s3():
    import s3fs
    return s3fs.S3FileSystem(key=ENV["CEPH_ACCESS_KEY_ID"], secret=ENV["CEPH_SECRET_ACCESS_KEY"],
                             client_kwargs={"endpoint_url": f"http://127.0.0.1:{int(ENV['CEPH_RGW_HOST_PORT'])}"},
                             anon=False)


def ensure_bucket(name):
    fs = s3()
    if not fs.exists(name):
        fs.mkdir(name)
    return fs


def baseline(serving, marker, kafka, rid, ns, topic):
    serving.write_staging("g1", marker["accepted_rows"])
    serving.exchange("g1")
    from publication import _record, _write
    rec = _record(f"{rid}-g1", "g1", marker, kafka,
                  {r["partition"]: [r["offset"], r["offset"]] for r in kafka["new_records"]})
    rec["serving_digest"] = rows_digest(marker["full_iceberg_output"])
    rec["visibility_status"] = "VISIBLE"
    _write(serving, rec, "PUBLISHED")
    return rec


def _reader_start(ns, db, allowed, expected_gen, out, duration=10.0):
    cmd = [sys.executable, str(CFG_BASE / "scripts" / "reader.py"),
           "--ns", ns, "--db", db, "--allowed", json.dumps(allowed),
           "--expected-gen", expected_gen, "--duration", str(duration), "--out", str(out)]
    return subprocess.Popen(cmd, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def run_rec(name, inject, generation, rid_all=None):
    rid = run_id()
    raw = RAW / rid
    raw.mkdir(parents=True, exist_ok=True)
    topic = f"stage54c.{rid}.events"
    ns = ident("s54c_" + rid + "_" + name.replace("-", "_"))
    bucket = f"s54c-{rid}".lower()
    db = ident("s54c_" + rid + "_" + name.replace("-", "_"))
    fs = ensure_bucket(bucket)
    from adapters import Serving
    serving = Serving(db)
    owned = {"topic": topic, "ns": ns, "bucket": bucket, "db": db,
             "tables": ["events"], "owner": "stage54c-research", "authorized": True}
    result = {"scenario": name, "run_id": rid, "inject": inject, "generation": generation,
              "namespace": ns, "serving_db": db, "topic": topic}
    reader = None
    try:
        # baseline published generation g1
        base_cases = rec_cases(name)
        k1 = kafka_publish(topic, base_cases)
        write_json(raw / "kafka_g1.json", k1)
        m1 = spark_commit(rid, ns, topic, bucket, "g1")
        write_json(raw / "spark_g1.json", m1)
        baseline(serving, m1, k1, rid, ns, topic)

        allowed = [c["event_id"] for c in base_cases]
        reader = _reader_start(ns, db, allowed, generation, raw / "reader.jsonl", duration=50.0)

        # replacement generation cases (corrected amounts)
        new_cases = [dict(c, amount_cents=c["amount_cents"] + 1000, case_id=c["case_id"] + "n",
                          correction_version=1) for c in base_cases]
        k2 = kafka_publish(topic, new_cases)
        write_json(raw / "kafka_g2.json", k2)
        result["kafka_verification"] = {"g1": k1["verified"], "g2": k2["verified"],
                                        "topic_id": k2["topic_id"],
                                        "g2_initial_end_offsets": k2["initial_end_offsets"],
                                        "g2_final_end_offsets": k2["final_end_offsets"],
                                        "g2_event_fingerprints": [r["event_fingerprint"] for r in k2["new_records"]]}

        gen = generation
        if inject == "before_iceberg":
            from publication import _record, _write
            rec = _record(f"{rid}-{gen}", gen, m1, k2, {})
            rec["visibility_status"] = "HIDDEN"
            rec = _write(serving, rec, "VALIDATED")
            rec = _write(serving, rec, "BLOCKED", failure="injected_before_iceberg_commit")
            marker, recon = None, None
            result["publication"] = {"final_status": rec["status"], "failure_history": rec["failure_history"]}
        else:
            marker = spark_commit(rid, ns, topic, bucket, gen)
            write_json(raw / "spark_g2.json", marker)
            exp_cur = "g0" if name == "REC-06" else "g1"
            rec, recon = publish(serving, marker, k2, f"{rid}-{gen}", gen,
                                 inject=inject, expected_current_gen=exp_cur)
            result["publication"] = {"final_status": rec["status"], "failure_history": rec["failure_history"],
                                     "reconciliation_status": rec["reconciliation_status"]}
            result["reconciliation"] = recon
            result["recoveries"] = []
            if rec["status"] == "BLOCKED" and name != "REC-06":
                for _ in range(2):
                    result["recoveries"].append(recover(serving, marker, f"{rid}-{gen}", gen, recon))
            final_rows = [r for r in serving.ledger_rows() if r[1] == gen]
            states = [r[2] for r in final_rows]
            if states:
                result["publication"]["final_status"] = (
                    "PUBLISHED" if "PUBLISHED" in states else
                    "BLOCKED" if "BLOCKED" in states else states[-1])
                result["publication"]["reconciliation_status"] = final_rows[-1][3]
            ceph = ceph_recoverable(marker)
            result["recoverability"] = ceph
            write_json(raw / "recoverability.json", ceph)

        result["ledger"] = serving.ledger_rows()
        result["final_published_generation"] = serving.current_generation()[0]
        pub_rows = serving.read("serving_published") if serving.current_generation()[0] else []
        trino = trino_read(ns)
        result["final_rows"] = {"clickhouse": pub_rows, "trino": pub_rows and [
            [r[0], r[1], r[2], r[3], r[4], r[5], r[6], r[7], r[8]] for r in trino["rows"]] or []}
        result["trino_snapshots"] = trino["snapshots"]
        write_json(raw / "final_outputs.json", result["final_rows"])
        write_json(raw / "trino.json", trino)
        write_json(raw / "result.json", result)
    finally:
        if reader is not None:
            try:
                reader.wait(timeout=90)
            except subprocess.TimeoutExpired:
                reader.kill()
                reader.wait()
        write_json(raw / "cleanup.json", cleanup(owned))
    return result


def run_dset003(kind):
    rid = run_id()
    raw = RAW / rid
    raw.mkdir(parents=True, exist_ok=True)
    topic = f"stage54c.{rid}.d3.events"
    ns = ident("s54c_" + rid + "_d3")
    bucket = f"s54c-{rid}".lower()
    db = ident("s54c_" + rid + "_d3")
    ensure_bucket(bucket)
    cases, manifest = dset003_cases(kind)
    from adapters import Serving
    serving = Serving(db)
    owned = {"topic": topic, "ns": ns, "bucket": bucket, "db": db, "tables": ["events"],
             "owner": "stage54c-research", "authorized": True}
    try:
        k = kafka_publish(topic, cases)
        write_json(raw / "kafka.json", k)
        m = spark_commit(rid, ns, topic, bucket, "g1", config="Q1",
                         declared=manifest["declared_total_amount_cents"])
        write_json(raw / "spark.json", m)
        from publication import _record, _write
        rec = _record(f"{rid}-d3", "g1", m, k, {})
        if m["batch_blocked"]:
            rec = _write(serving, rec, "BLOCKED", failure="DSET_003_batch_block")
        else:
            serving.write_staging("g1", m["accepted_rows"])
            serving.exchange("g1")
            rec["serving_digest"] = rows_digest(m["full_iceberg_output"])
            rec["visibility_status"] = "VISIBLE"
            rec = _write(serving, rec, "PUBLISHED")
        out = {"kind": kind, "blocked": m["batch_blocked"], "dataset_result": m["dataset_result"],
               "accepted": [r["case_id"] for r in m["accepted_rows"]],
               "final_values": {r["event_id"]: r["amount_cents"] for r in m["accepted_rows"]},
               "status": rec["status"], "kafka_verified": k["verified"]}
        write_json(raw / "result.json", out)
        return out
    finally:
        write_json(raw / "cleanup.json", cleanup(owned))


def run_ret(name, rid_all=None):
    rid = run_id()
    raw = RAW / rid
    raw.mkdir(parents=True, exist_ok=True)
    topic = f"stage54c.{rid}.ret.events"
    ns = ident("s54c_" + rid + "_ret")
    bucket = f"s54c-{rid}".lower()
    db = ident("s54c_" + rid + "_ret")
    ensure_bucket(bucket)
    from adapters import Serving
    serving = Serving(db)
    owned = {"topic": topic, "ns": ns, "bucket": bucket, "db": db, "tables": ["events"],
             "owner": "stage54c-research", "authorized": True}
    result = {"scenario": name, "run_id": rid, "namespace": ns, "db": db}
    try:
        cases = retention_cases()
        k = kafka_publish(topic, cases)
        write_json(raw / "kafka.json", k)
        marker = None
        if name != "RET-02":
            marker = spark_commit(rid, ns, topic, bucket, "g1")
            write_json(raw / "spark.json", marker)
        rows_to_stage = marker["accepted_rows"] if marker else [
            {**c, "contract_version": "1.0.0", "publication_generation": "g1",
             "source_partition": 0, "source_offset": i} for i, c in enumerate(cases)]
        serving.write_staging("g1", rows_to_stage)
        serving.exchange("g1")
        before = serving.read("serving_published")
        result["serving_before"] = len(before)
        result["parts_before"] = serving.parts()
        recoverability = ceph_recoverable(marker, inject_unavailable=(name == "RET-03")) if marker else {
            "verified": False, "reason": "no persistent commit"}
        expected_digest = rows_digest(marker["full_iceberg_output"]) if marker else None
        staged_digest = rows_digest(before)
        stale_meta = name == "RET-04"
        version_changed = False
        if name == "RET-05":
            ch = ch_client()
            ch.command(f"ALTER TABLE {db}.serving_published UPDATE amount_cents = amount_cents + 1 "
                       "WHERE event_id = 'e920000'")
            version_changed = True
        conditions = {
            "persistent_committed": bool(marker and marker.get("current_snapshot_id")),
            "snapshot_files_recoverable": bool(recoverability["verified"]),
            "authoritative_version_consistent": not version_changed and (expected_digest is None or expected_digest == staged_digest),
            "retention_policy_permits": True,
            "decision_valid_at_removal": not stale_meta,
        }
        decision = "remove" if all(conditions.values()) else "defer"
        removed = 0
        if decision == "remove":
            removed = serving.delete_events([r[0] for r in before])
            ch_client().command(f"OPTIMIZE TABLE {db}.serving_published FINAL")
        after = serving.read("serving_published")
        result.update({"conditions": conditions, "decision": decision, "removed": removed,
                       "serving_after": len(after), "parts_after": serving.parts(),
                       "recoverability": recoverability,
                       "physical_storage_movement": {"parts_before": result["parts_before"],
                                                    "parts_after": serving.parts()}})
        if name in ("RET-01", "RET-06") and decision == "remove":
            trino = trino_read(ns)
            result["reconstructed_from_iceberg"] = trino["rows"]
        write_json(raw / "result.json", result)
        write_json(raw / "trino.json", trino_read(ns) if marker else {})
        return result
    finally:
        write_json(raw / "cleanup.json", cleanup(owned))


def main():
    for p in (RESULTS, RAW):
        p.mkdir(parents=True, exist_ok=True)
    write_json(RESULTS / "oracle_path.json", {"path": str((write_oracle().relative_to(BASE))),
                                              "sha256": sha256_file(BASE / "oracle" / "stage54c_oracle.json")})
    runs = {"rec": [], "d3": [], "ret": []}
    for name, inject, gen in [("REC-01", None, "g2"), ("REC-02", "before_iceberg", "g2"),
                              ("REC-03", "after_iceberg_before_serving", "g2"),
                              ("REC-04", "partial_serving", "g2"),
                              ("REC-05", "after_serving_before_visibility", "g2"),
                              ("REC-06", "obsolete_writer", "g0"),
                              ("REC-07", None, "g2")]:
        runs["rec"].append(run_rec(name, inject, gen))
    for kind in ("valid", "invalid", "corrected", "unsafe_partial"):
        runs["d3"].append(run_dset003(kind))
    for name in ("RET-01", "RET-02", "RET-03", "RET-04", "RET-05", "RET-06"):
        runs["ret"].append(run_ret(name))
    write_json(RESULTS / "all_runs_stage54c.json", {"generated_at": utc_now(), "runs": runs})
    print(json.dumps({"rec": len(runs["rec"]), "d3": len(runs["d3"]), "ret": len(runs["ret"])}, indent=2))


if __name__ == "__main__":
    main()
