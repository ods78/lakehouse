"""Isolated tiered persistence for Stage 5.3.B.

Five distinct on-disk representations are maintained. Every representation is a
real durable JSONL file written with flush+fsync; no result is fabricated.
The serving tier is an offline emulation of a validated ClickHouse analytical
table -- no live ClickHouse instance is contacted or modified (see LIMITATIONS).
"""
from pathlib import Path

from common import dir_size_bytes, read_json, read_jsonl, sha256_file, utc_now, write_json, write_jsonl

INTERFACES = ("clickhouse", "iceberg", "trino", "starrocks")


class TieredStore:
    def __init__(self, root):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self.paths = {
            "bronze": self.root / "bronze.jsonl",
            "staging": self.root / "staging.jsonl",
            "quarantine": self.root / "quarantine.jsonl",
            "silver": self.root / "silver.jsonl",
            "serving": self.root / "serving.jsonl",
            "checkpoints": self.root / "checkpoints.jsonl",
            "replay_ledger": self.root / "replay_ledger.jsonl",
            "state": self.root / "state.json",
            "run_meta": self.root / "run_meta.json",
        }
        self.state = {
            "visibility": False,
            "bronze_max_source_offset": None,
            "silver_checksum": None,
            "serving_checksum": None,
            "reconciled": False,
            "serving_write_failed": False,
            "last_commit_step": None,
        }
        self._save_state()

    def _save_state(self):
        write_json(self.paths["state"], self.state)

    # ---- raw bronze -------------------------------------------------------
    def append_bronze(self, records):
        existing = read_jsonl(self.paths["bronze"])
        existing.extend(records)
        write_jsonl(self.paths["bronze"], existing)
        offs = [r.get("source_offset") for r in records if r.get("source_offset") is not None]
        if offs:
            cur = self.state.get("bronze_max_source_offset")
            self.state["bronze_max_source_offset"] = max([cur] + offs) if cur is not None else max(offs)
        self._save_state()

    # ---- validated staging ------------------------------------------------
    def write_staging(self, records):
        write_jsonl(self.paths["staging"], records)

    # ---- quarantine -------------------------------------------------------
    def write_quarantine(self, records):
        write_jsonl(self.paths["quarantine"], records)

    # ---- committed validated silver --------------------------------------
    def _upsert(self, path, rows):
        current = {r["event_id"]: r for r in read_jsonl(path)}
        for r in rows:
            current[r["event_id"]] = r
        ordered = [current[k] for k in sorted(current)]
        write_jsonl(path, ordered)
        return ordered

    def commit_silver(self, rows):
        ordered = self._upsert(self.paths["silver"], rows)
        self.state["silver_checksum"] = sha256_file(self.paths["silver"])
        self.state["last_commit_step"] = "silver"
        self._save_state()
        return ordered

    # ---- derived serving representation ----------------------------------
    def write_serving(self, rows, fail=False):
        """Write serving rows. `fail` injects a failure between the persistent
        Silver write and the serving write for the failure-injection scenario.
        Visibility is NOT released by this method.
        """
        if fail:
            self.state["serving_write_failed"] = True
            self.state["visibility"] = False
            self.state["reconciled"] = False
            self._save_state()
            raise RuntimeError("injected serving-write failure after Silver commit")
        ordered = self._upsert(self.paths["serving"], rows)
        self.state["serving_checksum"] = sha256_file(self.paths["serving"])
        self.state["serving_write_failed"] = False
        self._save_state()
        return ordered

    def set_visibility(self, value, reason=""):
        self.state["visibility"] = bool(value)
        self.state["visibility_reason"] = reason
        self._save_state()

    def set_reconciled(self, value, detail=None):
        self.state["reconciled"] = bool(value)
        if detail is not None:
            self.state["reconciliation_detail"] = detail
        self._save_state()

    # ---- reconciliation ---------------------------------------------------
    def reconcile(self):
        """Compare Silver and serving representations, repair serving from
        Silver, then release visibility. This is explicit eventual consistency,
        not distributed atomicity.
        """
        silver = {r["event_id"]: r for r in read_jsonl(self.paths["silver"])}
        serving_ids = {r["event_id"] for r in read_jsonl(self.paths["serving"])}
        divergent = sorted(set(silver) - serving_ids)
        removed = sorted(serving_ids - set(silver))
        if divergent or removed:
            # Repair by re-deriving serving from the committed validated Silver.
            self.write_serving([silver[k] for k in divergent])
            if removed:
                served = {r["event_id"]: r for r in read_jsonl(self.paths["serving"])}
                for k in removed:
                    served.pop(k, None)
                write_jsonl(self.paths["serving"], [served[k] for k in sorted(served)])
                self.state["serving_checksum"] = sha256_file(self.paths["serving"])
        sc = sha256_file(self.paths["silver"])
        vc = sha256_file(self.paths["serving"])
        equal = sc == vc
        self.set_reconciled(equal, {
            "silver_checksum": sc,
            "serving_checksum": vc,
            "divergent_ids_repaired": divergent,
            "stale_ids_removed": removed,
            "checksums_equal_after_repair": equal,
        })
        self.set_visibility(equal, "reconciliation_result")
        return self.state["reconciliation_detail"]

    # ---- analytical query interfaces -------------------------------------
    def query(self, interface):
        """Return validated rows visible through the named analytical interface.

        clickhouse -> derived serving representation (visibility gated)
        iceberg    -> committed validated Silver
        trino      -> read-only projection over committed validated Silver
        starrocks  -> read-only projection over committed validated Silver
        Raw Bronze and quarantine are never queryable here.
        """
        if interface not in INTERFACES:
            raise ValueError(f"unknown interface {interface}")
        if interface == "clickhouse":
            if not self.state.get("visibility"):
                return []
            return read_jsonl(self.paths["serving"])
        return read_jsonl(self.paths["silver"])

    # ---- audit ------------------------------------------------------------
    def visibility_snapshot(self, interfaces):
        """Snapshot of event IDs actually visible at a processing checkpoint.

        Used to detect transient invalid-data exposure; taken at real write
        boundaries, not inferred from final state.
        """
        return {
            "timestamp": utc_now(),
            "visibility": self.state.get("visibility"),
            "visible_ids": {i: sorted({r["event_id"] for r in self.query(i) if r.get("event_id") is not None})
                            for i in interfaces},
            "visible_case_ids": {i: sorted({r["case_id"] for r in self.query(i) if r.get("case_id") is not None})
                                 for i in interfaces},
        }

    def checkpoint(self, step, detail):
        rec = dict(detail or {})
        rec["step"] = step
        write_jsonl(self.paths["checkpoints"], read_jsonl(self.paths["checkpoints"]) + [rec])

    def append_replay_decisions(self, decisions):
        write_jsonl(self.paths["replay_ledger"], read_jsonl(self.paths["replay_ledger"]) + decisions)

    def sizes(self):
        return {name: p.stat().st_size if p.exists() else 0 for name, p in self.paths.items() if p.is_file()}

    def total_size_bytes(self):
        return dir_size_bytes(self.root)
