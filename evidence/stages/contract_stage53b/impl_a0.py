"""A0 -- preserved existing architecture baseline (isolated reimplementation).

Mechanisms reproduced from the deployed pipeline (see enforcement_inspection.json):
  * Kafka Connect JsonConverter JSON envelope decode (with mandatory decoding).
  * Permissive Spark-style parsing: missing fields become null, wrong types are
    not rejected at parse time.
  * Existing Silver deduplication: row_number over customer_id ordered by
    source offset descending, keep latest.
  * Post-write quality checking: findings are logged but published rows are not
    retracted (Great Expectations runs after silver is written).
  * Existing analytical publication: serving view derived from Silver.

No contract, validation boundary, quarantine, replay, or visibility gate exists.
"""
import time

from common import IMPL_VERSION, perf_ns, utc_now
from store import INTERFACES, TieredStore
from wire import decode
from workloads import materialise


def run_a0(cases, run_id, workspace, config, experiment="stage53b"):
    store = TieredStore(f"{workspace}/{run_id}")
    bronze = materialise(cases, run_id, experiment)
    store.append_bronze(bronze)

    meter_start = perf_ns()
    decoded = []
    decode_rejected = []
    for b in bronze:
        payload, schema, err = decode(b["wire"])
        if err:
            decode_rejected.append({"case_id": b["case_id"], "reason": err})
            continue
        # Permissive parse: missing fields -> None, types are not enforced.
        norm = {
            "event_id": payload.get("event_id"),
            "customer_id": payload.get("customer_id"),
            "amount_cents": payload.get("amount_cents"),
        }
        decoded.append({
            "case_id": b["case_id"], "event_id": norm["event_id"],
            "customer_id": norm["customer_id"], "amount_cents": norm["amount_cents"],
            "source_offset": b["source_offset"], "source_partition": b["source_partition"],
            "correction_version": b.get("correction_version", 0),
        })
    store.write_staging([{**d, "decision": "decoded_permissively", "violations": []} for d in decoded])

    # Existing dedup: latest event per customer_id (None key kept separately).
    best = {}
    for d in sorted(decoded, key=lambda x: x["source_offset"]):
        key = d["customer_id"]
        best[key] = d
    silver_rows = []
    for key in sorted(best, key=lambda k: str(k)):
        d = best[key]
        silver_rows.append({
            "event_id": d["event_id"], "case_id": d["case_id"],
            "customer_id": d["customer_id"], "amount_cents": d["amount_cents"],
            "source_offset": d["source_offset"], "correction_version": d["correction_version"],
            "contract_version": None, "architecture": "A0",
        })
    store.commit_silver(silver_rows)
    store.checkpoint("after_silver", store.visibility_snapshot(INTERFACES))

    store.write_serving([dict(r) for r in silver_rows])
    store.set_visibility(True, "A0_publication_without_validation_boundary")
    store.checkpoint("after_serving_visible", store.visibility_snapshot(INTERFACES))

    # Post-write quality check (analogous to the deployed GX gate): observe
    # findings but do not retract published rows.
    problems = []
    for r in silver_rows:
        missing = [f for f in ("event_id", "customer_id", "amount_cents") if r.get(f) is None]
        if missing:
            problems.append({"case_id": r["case_id"], "rule": "post_write_non_null", "fields": missing})
    store.checkpoint("post_write_quality_check", {"findings": len(problems), "retracted": 0})

    visible = {i: {r["event_id"] for r in store.query(i)} for i in INTERFACES}
    visible_cases = {i: {r["case_id"] for r in store.query(i)} for i in INTERFACES}
    observations = []
    for b in bronze:
        eid = b.get("event_id")
        decisions = "decode_rejected" if any(x["case_id"] == b["case_id"] for x in decode_rejected) else "published_permissive"
        pub_ifaces = [i for i in INTERFACES if b["case_id"] in visible_cases[i]]
        observations.append({
            "case_id": b["case_id"], "event_id": eid,
            "detected_invalid": False,
            "published_interfaces": pub_ifaces,
            "published_validated": bool(pub_ifaces),
            "decision": decisions, "violations": [], "quarantined": False,
            "contract_version": None, "architecture": "A0",
            "source_partition": b["source_partition"], "source_offset": b["source_offset"],
            "correction_version": b.get("correction_version", 0),
        })
    from common import write_jsonl
    write_jsonl(f"{workspace}/{run_id}/observations.jsonl", observations)

    meta = {
        "run_id": run_id, "implementation": "A0", "implementation_version": IMPL_VERSION,
        "configuration": config.as_dict(),
        "experiment": experiment, "case_count": len(cases),
        "decode_rejected": len(decode_rejected),
        "silver_rows": len(silver_rows),
        "post_write_findings": len(problems),
        "post_write_retracted": 0,
        "decoded_ns": perf_ns() - meter_start,
        "start_utc": utc_now(),
    }
    from common import write_json
    write_json(f"{workspace}/{run_id}/run_meta.json", meta)
    return meta
