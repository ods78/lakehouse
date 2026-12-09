"""Durable publication state machine, reconciliation and recovery (Stage 5.4.C).

No distributed atomicity is claimed. Visibility is released only by an explicit
ClickHouse table exchange after reconciliation succeeds, and only for a generation
whose token is not obsolete.
"""
from collections import Counter
from datetime import datetime, timezone

from adapters import canonical, digest


def rows_digest(rows):
    return digest(sorted(tuple(r) for r in rows))


def reconcile(persistent_rows, staged_rows):
    p, s = Counter(tuple(r) for r in persistent_rows), Counter(tuple(r) for r in staged_rows)
    missing = list((p - s).elements())
    unexpected = list((s - p).elements())
    p_by_key = {(r[0], r[1]): r for r in persistent_rows}
    s_by_key = {(r[0], r[1]): r for r in staged_rows}
    attribute_mismatch = []
    for k in set(p_by_key) & set(s_by_key):
        if p_by_key[k] != s_by_key[k]:
            attribute_mismatch.append({"case_id": k[1], "event_id": k[0],
                                       "persistent": list(p_by_key[k]), "staged": list(s_by_key[k])})
    p_mult, s_mult = Counter(r[0] for r in persistent_rows), Counter(r[0] for r in staged_rows)
    duplicate_mismatch = {k: {"persistent": v, "staged": s_mult.get(k, 0)}
                          for k, v in p_mult.items() if v != s_mult.get(k, 0)}
    return {
        "persistent_digest": rows_digest(persistent_rows),
        "staged_digest": rows_digest(staged_rows),
        "digest_equal": rows_digest(persistent_rows) == rows_digest(staged_rows),
        "missing": missing, "unexpected": unexpected,
        "attribute_mismatch": attribute_mismatch,
        "duplicate_mismatch": duplicate_mismatch,
    }


def _record(pub_id, gen, marker, kafka, source_offsets):
    return {
        "publication_id": pub_id, "generation": gen,
        "contract_version": "1.0.0",
        "source_offsets": canonical(source_offsets),
        "iceberg_table": f"lakehouse.{marker['namespace']}.events",
        "iceberg_snapshot_id": marker.get("current_snapshot_id"),
        "persistent_digest": rows_digest(marker["full_iceberg_output"]),
        "serving_digest": "", "status": "VALIDATED",
        "reconciliation_status": "PENDING", "visibility_status": "HIDDEN",
        "failure_history": [], "created_at": datetime.utcnow(),
    }


def _write(serving, rec, status, failure=None, recon=None):
    rec["status"] = status
    rec["created_at"] = datetime.utcnow()
    if failure:
        rec["failure_history"].append({"at": datetime.now(timezone.utc).isoformat(), "failure": failure})
    if recon is not None:
        rec["reconciliation_status"] = "PASS" if recon["digest_equal"] else "FAIL"
    serving.ledger(rec)
    return rec


def publish(serving, marker, kafka, pub_id, gen, inject=None, expected_current_gen=None):
    """Execute one generation. `inject` is an adapter-controlled failure point."""
    source_offsets = {r["partition"]: [r["offset"], r["offset"]] for r in kafka["new_records"]}
    rec = _record(pub_id, gen, marker, kafka, source_offsets)
    _write(serving, rec, "VALIDATED")
    if inject == "before_iceberg":
        return _write(serving, rec, "BLOCKED", failure="before_iceberg_commit", recon=None), None

    _write(serving, rec, "PERSISTED")
    if inject == "after_iceberg_before_serving":
        return _write(serving, rec, "BLOCKED", failure="after_iceberg_before_serving"), None

    partial = inject == "partial_serving"
    written = serving.write_staging(gen, marker["accepted_rows"], partial=partial)
    staged = serving.read(f"staging_{gen}")
    rec["serving_digest"] = rows_digest(staged)
    _write(serving, rec, "STAGED")
    if partial:
        return _write(serving, rec, "BLOCKED",
                      failure=f"partial_serving_write:{written}of{len(marker['accepted_rows'])}"), None

    recon = reconcile(marker["full_iceberg_output"], staged)
    _write(serving, rec, "RECONCILED", recon=recon)
    if not recon["digest_equal"]:
        return _write(serving, rec, "BLOCKED", failure="reconciliation_mismatch", recon=recon), recon

    if inject == "after_serving_before_visibility":
        return _write(serving, rec, "BLOCKED", failure="after_serving_before_visibility_release"), recon

    current = serving.current_generation()[0]
    if expected_current_gen is not None and current != expected_current_gen:
        return _write(serving, rec, "BLOCKED",
                      failure=f"obsolete_writer:current={current}:attempted={gen}"), recon
    if current is not None and not str(gen) > str(current):
        return _write(serving, rec, "BLOCKED",
                      failure=f"stale_generation:current={current}:attempted={gen}"), recon

    serving.exchange(gen)
    rec["visibility_status"] = "VISIBLE"
    _write(serving, rec, "PUBLISHED", recon=recon)
    return rec, recon


def recover(serving, marker, pub_id, gen, recon=None):
    """Idempotent recovery from the last durable state."""
    rows = [r for r in serving.ledger_rows() if r[0] == pub_id and r[1] == gen]
    states = [r[2] for r in rows]
    actions = []
    if "PUBLISHED" in states:
        return {"action": "no_op_already_published", "states": states,
                "published_generation": serving.current_generation()[0]}
    serving.ensure_staging(gen)
    staged = serving.read(f"staging_{gen}")
    if rows_digest(staged) != rows_digest(marker["full_iceberg_output"]):
        serving.write_staging(gen, marker["accepted_rows"], partial=False)
        staged = serving.read(f"staging_{gen}")
        actions.append("rewrote_complete_staging_generation")
    rec = _record(pub_id, gen, marker, {"new_records": []}, {})
    rec["serving_digest"] = rows_digest(staged)
    recon2 = reconcile(marker["full_iceberg_output"], staged)
    _write(serving, rec, "RECONCILED", recon=recon2)
    actions.append("reconciled")
    serving.exchange(gen)
    rec["visibility_status"] = "VISIBLE"
    _write(serving, rec, "PUBLISHED", recon=recon2)
    actions.append("released_visibility")
    return {"action": "recovered", "actions": actions, "states": states + ["PUBLISHED"],
            "published_generation": serving.current_generation()[0]}
