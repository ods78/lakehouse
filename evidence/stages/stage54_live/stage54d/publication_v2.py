"""Narrow Stage 5.4.D supplement to Stage 5.4.C publication mechanism.

Bounded corrections only:
  1 recheck reconciliation before every recovery exchange
  2 reject obsolete generation recovery attempts
  3 preserve complete min/max source offsets per partition
  4 complete-state reader scoring lives in reader_v2.py
  5 validated Iceberg view materialised only for published generations
No distributed atomicity is claimed.
"""
from collections import Counter
from datetime import datetime, timezone

from adapters import digest


def rows_digest(rows):
    return digest(sorted(tuple(r) for r in rows))


def reconcile(persistent_rows, staged_rows):
    p, s = Counter(tuple(r) for r in persistent_rows), Counter(tuple(r) for r in staged_rows)
    missing = list((p - s).elements())
    unexpected = list((s - p).elements())
    pk = {(r[0], r[1]): r for r in persistent_rows}
    sk = {(r[0], r[1]): r for r in staged_rows}
    attr = [{"case_id": k[1], "event_id": k[0], "persistent": list(pk[k]), "staged": list(sk[k])}
            for k in set(pk) & set(sk) if pk[k] != sk[k]]
    pm, sm = Counter(r[0] for r in persistent_rows), Counter(r[0] for r in staged_rows)
    dup = {k: {"persistent": v, "staged": sm.get(k, 0)} for k, v in pm.items() if v != sm.get(k, 0)}
    return {"persistent_digest": rows_digest(persistent_rows), "staged_digest": rows_digest(staged_rows),
            "digest_equal": rows_digest(persistent_rows) == rows_digest(staged_rows),
            "missing": missing, "unexpected": unexpected, "attribute_mismatch": attr,
            "duplicate_mismatch": dup}


def offsets_full(kafka):
    per = {}
    for r in kafka.get("new_records", []):
        p = str(r["partition"])
        o = r["offset"]
        cur = per.setdefault(p, {"min": o, "max": o, "count": 0})
        cur["min"] = min(cur["min"], o)
        cur["max"] = max(cur["max"], o)
        cur["count"] += 1
    return {"per_partition": per,
            "event_fingerprints": [r.get("event_fingerprint") for r in kafka.get("new_records", [])]}


def _rec(pub_id, gen, marker, kafka):
    return {
        "publication_id": pub_id, "generation": gen, "contract_version": "1.0.0",
        "source_offsets": offsets_full(kafka),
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
        rec["failure_history"].append({"at": datetime.utcnow().isoformat(), "failure": failure})
    if recon is not None:
        rec["reconciliation_status"] = "PASS" if recon["digest_equal"] else "FAIL"
    serving.ledger(rec)
    return rec


def publish(serving, marker, kafka, pub_id, gen, inject=None):
    rec = _rec(pub_id, gen, marker, kafka)
    _write(serving, rec, "VALIDATED")
    if inject == "before_iceberg":
        return _write(serving, rec, "BLOCKED", failure="before_iceberg_commit"), None
    _write(serving, rec, "PERSISTED")
    if inject == "after_iceberg_before_serving":
        return _write(serving, rec, "BLOCKED", failure="after_iceberg_before_serving"), None
    partial = inject == "partial_serving"
    serving.write_staging(gen, marker["accepted_rows"], partial=partial)
    staged = serving.read(f"staging_{gen}")
    rec["serving_digest"] = rows_digest(staged)
    _write(serving, rec, "STAGED")
    recon = reconcile(marker["full_iceberg_output"], staged)
    _write(serving, rec, "RECONCILED", recon=recon)
    if not recon["digest_equal"]:
        return _write(serving, rec, "BLOCKED", failure="reconciliation_mismatch", recon=recon), recon
    if inject == "after_serving_before_visibility":
        return _write(serving, rec, "BLOCKED", failure="after_serving_before_visibility_release"), recon
    current = serving.current_generation()[0]
    if current is not None and str(gen) <= str(current):
        return _write(serving, rec, "BLOCKED", failure=f"obsolete_generation:{current}:{gen}"), recon
    serving.exchange(gen)
    rec["visibility_status"] = "VISIBLE"
    _write(serving, rec, "PUBLISHED", recon=recon)
    return rec, recon


def recover_v2(serving, marker, pub_id, gen):
    """Recovery with mandatory re-reconciliation and obsolete-generation rejection."""
    current = serving.current_generation()[0]
    if current is not None and str(gen) <= str(current):
        return {"action": "rejected_obsolete", "attempted": gen, "current": current}
    states = [r[2] for r in serving.ledger_rows() if r[0] == pub_id and r[1] == gen]
    if "PUBLISHED" in states:
        return {"action": "no_op_already_published", "current": current}
    serving.ensure_staging(gen)
    staged = serving.read(f"staging_{gen}")
    actions = []
    if rows_digest(staged) != rows_digest(marker["full_iceberg_output"]):
        serving.write_staging(gen, marker["accepted_rows"], partial=False)
        staged = serving.read(f"staging_{gen}")
        actions.append("rewrote_staging")
    recon = reconcile(marker["full_iceberg_output"], staged)
    if not recon["digest_equal"]:
        return {"action": "blocked_reconciliation_failed", "reconciliation": recon, "actions": actions}
    # Correction 1: recheck immediately before exchange.
    staged_again = serving.read(f"staging_{gen}")
    recon2 = reconcile(marker["full_iceberg_output"], staged_again)
    if not recon2["digest_equal"]:
        return {"action": "blocked_recheck_failed", "reconciliation": recon2, "actions": actions}
    rec = _rec(pub_id, gen, marker, {"new_records": []})
    rec["serving_digest"] = rows_digest(staged_again)
    _write(serving, rec, "RECONCILED", recon=recon2)
    if serving.current_generation()[0] != current:
        return {"action": "blocked_generation_changed_during_recovery", "current": serving.current_generation()[0]}
    serving.exchange(gen)
    rec["visibility_status"] = "VISIBLE"
    _write(serving, rec, "PUBLISHED", recon=recon2)
    actions.append("exchanged_after_recheck")
    return {"action": "recovered", "actions": actions, "generation": gen}
