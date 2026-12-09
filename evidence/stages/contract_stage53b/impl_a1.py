"""A1 -- experimental contract-driven publication architecture.

Implements the ten requested mechanisms: versioned contract, runtime structural
validation, semantic record validation, dataset-level integrity, pre-publication
boundary, quarantine routing, corrected-event replay, idempotent publication,
explicit analytical visibility control and cross-tier reconciliation.

This implementation NEVER reads an oracle or expected-label file.
"""
import json
import time

from common import IMPL_VERSION, perf_ns, utc_now, write_json, write_jsonl
from contract import Contract
from store import INTERFACES, TieredStore
from wire import decode
from workloads import materialise


def run_a1(cases, run_id, workspace, config, experiment="stage53b",
           contract=None, options=None, manifest=None):
    contract = contract or Contract()
    options = options or {}
    store = TieredStore(f"{workspace}/{run_id}")
    bronze = materialise(cases, run_id, experiment)
    store.append_bronze(bronze)

    # ---- decode (mandatory Kafka Connect JSON envelope constraints) --------
    t0 = perf_ns()
    decoded = []
    for b in bronze:
        payload, schema, err = decode(b["wire"])
        eid = (payload or {}).get("event_id") if isinstance(payload, dict) else None
        decoded.append({
            "case_id": b["case_id"], "event_id": eid or b.get("event_id"),
            "payload": payload, "schema": schema, "decode_error": err,
            "correction_version": b.get("correction_version", 0),
            "source_partition": b["source_partition"], "source_offset": b["source_offset"],
            "wire": b["wire"],
        })
    decode_ns = perf_ns() - t0

    # ---- record-level and dataset-level validation ------------------------
    t0 = perf_ns()
    for d in decoded:
        violations, decision = contract.validate_record(
            d["payload"], d["schema"], config, d["decode_error"])
        d["violations"] = violations
        d["record_decision"] = decision
    ds = contract.check_dataset(decoded, config, manifest)
    validation_ns = perf_ns() - t0

    # ---- identity resolution / idempotency --------------------------------
    groups = {}
    for d in decoded:
        groups.setdefault(d["event_id"], []).append(d)
    identity = {}
    for eid, items in groups.items():
        ranked = sorted(items, key=lambda x: (x["correction_version"], x["source_offset"]), reverse=True)
        winner = ranked[0]
        identity[winner["case_id"]] = "winner"
        for d in ranked[1:]:
            if d["correction_version"] < winner["correction_version"]:
                identity[d["case_id"]] = "superseded"
            elif d["correction_version"] == winner["correction_version"]:
                same = json.dumps(d["payload"], sort_keys=True) == json.dumps(winner["payload"], sort_keys=True)
                identity[d["case_id"]] = "ignored_idempotent" if same else "duplicate_conflict"
            else:
                identity[d["case_id"]] = "superseded"

    affected_tokens = set(ds.get("affected_event_ids", []))
    affected_groups = set(ds.get("affected_groups", []))
    idempotent_case_ids = set()
    for g in ds.get("idempotent_duplicates", []):
        idempotent_case_ids.update(g.get("case_ids", []))

    any_record_invalid = any(d["record_decision"] == "invalid" for d in decoded)
    batch_blocked = bool(ds["batch_blocked"]) or (
        config.quarantine_policy == "whole_batch" and (ds["failed"] or any_record_invalid))

    def dataset_affected(d):
        if batch_blocked:
            return True
        if f"{d['event_id']}#{d['case_id']}" in affected_tokens or d["event_id"] in affected_tokens:
            return True
        g = d["payload"].get("transaction_group") if isinstance(d["payload"], dict) else None
        return g is not None and g in affected_groups

    # ---- decisions ---------------------------------------------------------
    quarantine_records = []
    eligible = []
    observations = []
    replay_ledger = []
    ds_rule_ids = sorted({r["rule_id"] for r in ds.get("rules", [])})
    for d in decoded:
        rule_ids = [v["rule_id"] for v in d["violations"]]
        category = None
        detected = False
        quarantined = False
        if batch_blocked:
            decision = "batch_rejected"
            category = "dataset_level_batch"
            rule_ids = sorted(set(rule_ids + ds_rule_ids))
            detected = False
            quarantined = True
        elif d["record_decision"] == "invalid":
            decision = "record_quarantine"
            category = "record_level"
            detected = True
            quarantined = True
        elif dataset_affected(d):
            decision = "dataset_quarantine"
            category = "dataset_level"
            rule_ids = sorted(set(rule_ids + ds_rule_ids))
            detected = True
            quarantined = True
        elif identity[d["case_id"]] in ("superseded", "ignored_idempotent", "duplicate_conflict"):
            decision = identity[d["case_id"]]
            category = None
        else:
            decision = "published_validated"

        replay_status = identity[d["case_id"]]
        if replay_status in ("superseded", "ignored_idempotent"):
            replay_ledger.append({
                "case_id": d["case_id"], "event_id": d["event_id"],
                "correction_version": d["correction_version"],
                "decision": decision, "accepted": False,
                "timestamp": utc_now(), "experiment": experiment, "run_id": run_id,
            })

        if quarantined:
            quarantine_records.append({
                "case_id": d["case_id"], "event_id": d["event_id"],
                "original_payload": d["payload"], "original_wire": d["wire"],
                "violation_category": category, "rule_ids": rule_ids,
                "contract_version": contract.version,
                "processing_timestamp": utc_now(), "experiment": experiment, "run_id": run_id,
                "source_partition": d["source_partition"], "source_offset": d["source_offset"],
                "correction_version": d["correction_version"],
                "replay_status": replay_status if replay_status != "winner" else "not_applicable",
            })
        elif decision == "published_validated":
            eligible.append({
                "event_id": d["event_id"], "case_id": d["case_id"],
                "customer_id": d["payload"].get("customer_id"),
                "amount_cents": d["payload"].get("amount_cents"),
                "correction_version": d["correction_version"],
                "source_offset": d["source_offset"], "source_partition": d["source_partition"],
                "contract_version": contract.version, "architecture": "A1",
            })

        observations.append({
            "case_id": d["case_id"], "event_id": d["event_id"],
            "detected_invalid": detected, "published_validated": False,  # filled after publication
            "decision": decision, "violations": rule_ids, "quarantined": quarantined,
            "violation_category": category, "replay_status": replay_status,
            "contract_version": contract.version, "architecture": "A1",
            "source_partition": d["source_partition"], "source_offset": d["source_offset"],
            "correction_version": d["correction_version"],
        })

    # ---- pre-publication boundary and tiered writes -----------------------
    pub_start = perf_ns()
    t0 = perf_ns()
    store.write_staging([{
        "case_id": d["case_id"], "event_id": d["event_id"], "payload": d["payload"],
        "record_decision": d["record_decision"], "violations": d["violations"],
        "contract_version": contract.version,
    } for d in decoded])
    staging_ns = perf_ns() - t0

    t0 = perf_ns()
    store.write_quarantine(quarantine_records)
    quarantine_ns = perf_ns() - t0
    store.checkpoint("after_validation_boundary", store.visibility_snapshot(INTERFACES))

    t0 = perf_ns()
    store.commit_silver([dict(r) for r in eligible])
    silver_ns = perf_ns() - t0
    store.checkpoint("after_silver_commit", store.visibility_snapshot(INTERFACES))

    failure_injected = False
    t0 = perf_ns()
    try:
        store.write_serving([dict(r) for r in eligible], fail=bool(options.get("serving_write_failure")))
    except RuntimeError:
        failure_injected = True
    serving_write_ns = perf_ns() - t0
    store.checkpoint("after_serving_write", store.visibility_snapshot(INTERFACES))

    delay_ms = int(options.get("visibility_delay_ms", 0))
    if delay_ms:
        time.sleep(delay_ms / 1000.0)
        store.checkpoint("during_visibility_delay", store.visibility_snapshot(INTERFACES))

    t0 = perf_ns()
    reconciliation_detail = store.reconcile()
    reconcile_ns = perf_ns() - t0
    publication_ns = perf_ns() - pub_start
    store.checkpoint("after_reconciliation", store.visibility_snapshot(INTERFACES))

    store.append_replay_decisions(replay_ledger)

    # ---- observation of actual query visibility ---------------------------
    visible_cases = {i: {r["case_id"] for r in store.query(i)} for i in INTERFACES}
    for obs in observations:
        pub_ifaces = [i for i in INTERFACES if obs["case_id"] in visible_cases[i]]
        obs["published_interfaces"] = pub_ifaces
        obs["published_validated"] = bool(pub_ifaces)
    write_jsonl(f"{workspace}/{run_id}/observations.jsonl", observations)

    meta = {
        "run_id": run_id, "implementation": "A1", "implementation_version": IMPL_VERSION,
        "configuration": config.as_dict(), "experiment": experiment,
        "contract_version": contract.version, "dataset_id": contract.dataset_id,
        "case_count": len(cases),
        "decode_ns": decode_ns, "validation_ns": validation_ns,
        "staging_ns": staging_ns, "quarantine_ns": quarantine_ns,
        "silver_ns": silver_ns, "serving_write_ns": serving_write_ns,
        "reconcile_ns": reconcile_ns, "publication_ns": publication_ns,
        "dataset_result": ds, "batch_blocked": batch_blocked,
        "eligible_rows": len(eligible), "quarantined_rows": len(quarantine_records),
        "failure_injected": failure_injected,
        "reconciled": store.state.get("reconciled"),
        "visibility_final": store.state.get("visibility"),
        "reconciliation_detail": reconciliation_detail,
        "replay_decisions": replay_ledger,
        "start_utc": utc_now(),
    }
    write_json(f"{workspace}/{run_id}/run_meta.json", meta)
    return meta
