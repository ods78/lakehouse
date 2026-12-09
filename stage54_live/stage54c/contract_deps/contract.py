"""Versioned contract definition and validation engine (A1 experimental).

The engine reads ONLY contract_specification.json. It never reads oracle files
or any expected-label file. Violation categories and rule IDs are declared in
the contract and applied to observed payloads.
"""
import json
import re
from pathlib import Path

from common import read_json

SPEC_PATH = Path(__file__).with_name("contract_specification.json")


class Config:
    """Actual configuration combination recorded with every run."""

    def __init__(self, name, structural=False, semantic=False, dataset=False,
                 quarantine_policy="record", impl="A1"):
        self.name = name
        self.structural = structural
        self.semantic = semantic
        self.dataset = dataset
        self.quarantine_policy = quarantine_policy  # record | whole_batch | selective_group
        self.impl = impl

    def as_dict(self):
        return {
            "configuration": self.name,
            "structural_validation": self.structural,
            "semantic_validation": self.semantic,
            "dataset_validation": self.dataset,
            "quarantine_policy": self.quarantine_policy,
            "implementation": self.impl,
        }


C0 = Config("C0", structural=False, semantic=False, dataset=False, impl="A1")
C1 = Config("C1", structural=True, semantic=False, dataset=False, impl="A1")
C2 = Config("C2", structural=True, semantic=True, dataset=True,
            quarantine_policy="selective_group", impl="A1")
Q0 = Config("Q0", structural=True, semantic=True, dataset=True,
            quarantine_policy="whole_batch", impl="A1")
Q1 = Config("Q1", structural=True, semantic=True, dataset=True,
            quarantine_policy="selective_group", impl="A1")

CONFIGS = {"C0": C0, "C1": C1, "C2": C2, "Q0": Q0, "Q1": Q1}


class Contract:
    def __init__(self, path=SPEC_PATH):
        self.spec = read_json(path)
        self.rules = {}
        self.rules["NUM_001"] = next(r for r in self.spec["numeric_constraints"] if r["rule_id"] == "NUM_001")
        self.rules["DOM_001"] = next(r for r in self.spec["domain_constraints"] if r["rule_id"] == "DOM_001")
        self.rules["REF_001"] = next(r for r in self.spec["referential_integrity"] if r["rule_id"] == "REF_001")
        for r in self.spec["dataset_constraints"]:
            self.rules[r["rule_id"]] = r
        self._field_types = {f["name"]: f["type"] for f in self.spec["structural_schema"]["fields"]}
        self._required = set(self.spec["required_attributes"])
        self._pattern = next(f["pattern"] for f in self.spec["structural_schema"]["fields"] if f["name"] == "event_id")
        self.compiled_pattern = re.compile(self._pattern)

    @property
    def version(self):
        return self.spec["contract_version"]

    @property
    def dataset_id(self):
        return self.spec["dataset_id"]

    def schema_compatible(self, schema):
        """BACKWARD-style compatibility check against the contract schema."""
        fields = {f.get("field"): f.get("type") for f in schema.get("fields", []) if isinstance(f, dict)}
        missing = sorted(self._required - set(fields))
        if missing:
            return False, "SCHEMA_001:missing_required_fields:" + ",".join(missing)
        for name, typ in self._field_types.items():
            observed = fields.get(name)
            if observed != typ:
                return False, f"SCHEMA_002:type_mismatch:{name}:{observed}!={typ}"
        return True, None

    def validate_record(self, payload, schema, config, decode_error=None):
        """Return (violations, decision). Decision is valid|invalid."""
        v = []
        if decode_error:
            v.append({"rule_id": decode_error.split(":")[0], "category": "decode", "detail": decode_error})
            return v, "invalid"
        if not isinstance(payload, dict):
            v.append({"rule_id": "STRUCT_001", "category": "structural", "detail": "payload_not_object"})
            return v, "invalid"

        if config.structural:
            for name in sorted(self._required):
                if name not in payload:
                    v.append({"rule_id": "STRUCT_010", "category": "structural", "detail": f"missing_required_field:{name}"})
            eid = payload.get("event_id")
            if "event_id" in payload and (not isinstance(eid, str) or not self.compiled_pattern.match(eid)):
                v.append({"rule_id": "STRUCT_011", "category": "structural", "detail": "event_id_pattern"})
            if "customer_id" in payload:
                val = payload["customer_id"]
                if isinstance(val, bool) or not isinstance(val, int):
                    v.append({"rule_id": "STRUCT_012", "category": "structural", "detail": "customer_id_not_int32"})
            if "amount_cents" in payload:
                val = payload["amount_cents"]
                if isinstance(val, bool) or not isinstance(val, int):
                    v.append({"rule_id": "STRUCT_013", "category": "structural", "detail": "amount_cents_not_int64"})
            ok, detail = self.schema_compatible(schema or {})
            if not ok:
                v.append({"rule_id": detail.split(":")[0], "category": "schema_compatibility", "detail": detail})

        if config.semantic:
            amt = payload.get("amount_cents")
            if isinstance(amt, int) and not isinstance(amt, bool):
                if amt < self.rules["NUM_001"]["min"]:
                    v.append({"rule_id": "NUM_001", "category": "semantic", "detail": "amount_cents_below_min"})
            cid = payload.get("customer_id")
            if isinstance(cid, int) and not isinstance(cid, bool):
                if not (self.rules["DOM_001"]["min"] <= cid <= self.rules["DOM_001"]["max"]):
                    v.append({"rule_id": "DOM_001", "category": "semantic", "detail": "customer_id_out_of_domain"})
                    v.append({"rule_id": "REF_001", "category": "referential_integrity", "detail": "customer_id_not_in_reference_set"})

        return v, ("invalid" if v else "valid")

    def check_dataset(self, decoded, config, manifest=None):
        """Decoded items: list of {case_id, event_id, payload, ...}.

        Returns a dict describing dataset-level failures and the affected scope.
        Independent of record-level decisions so that dependent groups remain
        atomic under selective quarantine.
        """
        result = {
            "evaluated": config.dataset,
            "failed": False,
            "rules": [],
            "scope": "none",
            "affected_event_ids": [],
            "affected_groups": [],
            "batch_blocked": False,
        }
        if not config.dataset:
            return result

        # DSET_001 - identity uniqueness per (event_id, correction_version).
        # A higher correction version is a legitimate correction, not a
        # duplicate. Identical repeats of the same corrected event are
        # idempotent replays. Only conflicting payloads at the same identity
        # version are treated as violations.
        by_identity = {}
        for item in decoded:
            eid = item.get("event_id")
            if eid is not None:
                key = (eid, item.get("correction_version", 0))
                by_identity.setdefault(key, []).append(item)
        conflict_ids = []
        idempotent_groups = []
        for key, items in sorted(by_identity.items()):
            if len(items) < 2:
                continue
            fingerprints = {json.dumps(x.get("payload"), sort_keys=True) for x in items}
            if len(fingerprints) == 1:
                idempotent_groups.append({"event_id": key[0], "correction_version": key[1],
                                          "case_ids": [x["case_id"] for x in items]})
                continue
            conflict_ids.append(key[0])
            ranked = sorted(items, key=lambda x: x.get("source_offset", 0), reverse=True)
            result["affected_event_ids"].extend(x["event_id"] + f"#{x['case_id']}" for x in ranked[1:])
        result["idempotent_duplicates"] = idempotent_groups
        if conflict_ids:
            result["rules"].append({"rule_id": "DSET_001", "category": "dataset_identity",
                                    "detail": "conflicting_event_identity_versions", "ids": sorted(set(conflict_ids))})
            result["failed"] = True
            if result["scope"] in ("none", "record_set"):
                result["scope"] = "record_set"

        # DSET_002 - transactional group balance (all-or-nothing per group)
        groups = {}
        for item in decoded:
            g = item.get("payload", {}).get("transaction_group")
            if g is not None:
                groups.setdefault(g, []).append(item)
        bad_groups = []
        for g, items in sorted(groups.items()):
            declared = items[0]["payload"].get("group_total")
            if declared is None:
                continue
            amt = sum(x["payload"].get("amount_cents", 0) for x in items
                      if isinstance(x["payload"].get("amount_cents"), int))
            if amt != declared:
                bad_groups.append(g)
                result["affected_event_ids"].extend(x["event_id"] for x in items)
        if bad_groups:
            result["rules"].append({"rule_id": "DSET_002", "category": "dataset_integrity", "detail": "transaction_group_unbalanced", "groups": bad_groups})
            result["affected_groups"] = bad_groups
            result["failed"] = True
            result["scope"] = "group"

        # DSET_003 - batch amount manifest (whole batch is dependent)
        if manifest and manifest.get("declared_total_amount_cents") is not None:
            declared = manifest["declared_total_amount_cents"]
            amt = sum(x["payload"].get("amount_cents", 0) for x in decoded
                      if isinstance(x["payload"].get("amount_cents"), int))
            if amt != declared:
                result["rules"].append({"rule_id": "DSET_003", "category": "dataset_integrity", "detail": "batch_amount_sum_mismatch"})
                result["failed"] = True
                result["scope"] = "batch"
                result["batch_blocked"] = True
                result["affected_event_ids"] = sorted({x["event_id"] for x in decoded})

        return result


def load_contract():
    return Contract(SPEC_PATH)
