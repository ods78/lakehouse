"""Deterministic isolated workload builders and wire-record materialisation.

Only inputs are produced here. Expected outcomes are generated independently by
oracle_build.py and are never read by the implementation under test.
"""
import json
import random
from pathlib import Path

from common import read_jsonl, utc_now, write_json, write_jsonl
from wire import CONNECT_SCHEMA, encode, schema_signature

KIT_FIXTURES = Path(__file__).resolve().parent.parent / "contract_benchmark_kit" / "fixtures"


def load_supplied_fixture():
    cases = []
    for line in read_jsonl(KIT_FIXTURES / "inputs.jsonl"):
        p = line["payload"]
        cases.append({
            "case_id": line["case_id"],
            "event_id": p.get("event_id", line["case_id"]),
            "payload": p,
            "schema": dict(CONNECT_SCHEMA),
            "correction_version": 0,
            "source_partition": 0,
            "source_offset": int(line["case_id"][1:]),
        })
    return cases


def materialise(cases, run_id, experiment="stage53b"):
    """Turn cases into bronze ledger records using Kafka Connect JSON envelope."""
    out = []
    for i, c in enumerate(cases):
        schema = c.get("schema", CONNECT_SCHEMA)
        out.append({
            "case_id": c["case_id"],
            "event_id": c.get("event_id"),
            "wire": encode(c["payload"], schema),
            "wire_sha256": None,
            "schema_signature": schema_signature(schema),
            "correction_version": c.get("correction_version", 0),
            "source_partition": c.get("source_partition", 0),
            "source_offset": c.get("source_offset", i),
            "received_at": utc_now(),
            "experiment": experiment,
            "run_id": run_id,
        })
    return out


def generate_proportion(seed, n, proportion):
    """Deterministic synthetic dataset with a target invalid proportion."""
    rng = random.Random(seed)
    n_invalid = round(n * proportion)
    kinds = []
    for i in range(n):
        if i < n_invalid:
            kinds.append(["missing", "wrong_type", "negative", "unknown_customer"][i % 4])
        else:
            kinds.append("valid")
    rng.shuffle(kinds)
    cases = []
    for i, kind in enumerate(kinds):
        cid = f"p{i:07d}"
        payload = {
            "event_id": f"e{i:07d}",
            "customer_id": rng.randint(1, 100),
            "amount_cents": rng.randint(1, 100000),
        }
        if kind == "missing":
            payload.pop("amount_cents", None)
        elif kind == "wrong_type":
            payload["amount_cents"] = "not-an-integer"
        elif kind == "negative":
            payload["amount_cents"] = -1
        elif kind == "unknown_customer":
            payload["customer_id"] = 101
        cases.append({
            "case_id": cid,
            "event_id": payload["event_id"],
            "payload": payload,
            "schema": dict(CONNECT_SCHEMA),
            "correction_version": 0,
            "source_partition": i % 2,
            "source_offset": i,
            "kind": kind,
        })
    return cases, {"seed": seed, "count": n, "proportion": proportion,
                   "invalid_count": n_invalid,
                   "categories": {k: kinds.count(k) for k in sorted(set(kinds))}}


def _c(cid, eid, amt, cid_num, version=0, extra=None, schema=None, part=0, off=0):
    payload = {"event_id": eid, "customer_id": cid_num, "amount_cents": amt}
    if extra:
        payload.update(extra)
    return {
        "case_id": cid, "event_id": eid, "payload": payload,
        "schema": schema if schema is not None else dict(CONNECT_SCHEMA),
        "correction_version": version, "source_partition": part, "source_offset": off,
    }


def generate_scenarios():
    """Return {scenario_name: {description, cases, manifest, options}}."""
    compat_schema = {
        "type": "struct", "name": "contract_stage53b.CustomerEvent",
        "fields": CONNECT_SCHEMA["fields"] + [{"field": "city", "type": "string"}],
    }
    incompatible_schema = {
        "type": "struct", "name": "contract_stage53b.CustomerEvent",
        "fields": [
            {"field": "event_id", "type": "string"},
            {"field": "customer_id", "type": "int32"},
            {"field": "amount_cents", "type": "string"},
        ],
    }
    s = {}

    s["compatible_schema_evolution"] = {
        "description": "Optional field city added; BACKWARD-compatible schema evolution.",
        "cases": [_c("sc01a", "e900001", 100, 7, extra={"city": "Berlin"}, schema=compat_schema),
                  _c("sc01b", "e900002", 200, 8, extra={"city": "Paris"}, schema=compat_schema)],
        "manifest": None, "options": {},
    }

    s["incompatible_schema_evolution"] = {
        "description": "amount_cents type changed to string; incompatible with registered contract.",
        "cases": [_c("sc02a", "e900003", 100, 7, schema=incompatible_schema),
                  _c("sc02b", "e900004", 200, 8, schema=incompatible_schema)],
        "manifest": None, "options": {},
    }

    dup = [_c("sc03a", "e900005", 100, 7, version=0, off=0),
           _c("sc03b", "e900005", 150, 7, version=0, off=1),
           _c("sc03c", "e900005", 200, 7, version=1, off=2),
           _c("sc03d", "e900006", 300, 8, version=0, off=3)]
    s["duplicate_event_identity"] = {
        "description": "Conflicting duplicate at identity version 0 plus a legitimate correction; independent event e900006.",
        "cases": dup, "manifest": None, "options": {},
    }

    s["referential_integrity_violation"] = {
        "description": "customer_id 101 outside synthetic reference domain.",
        "cases": [_c("sc04a", "e900007", 100, 7, off=0),
                  _c("sc04b", "e900008", 200, 101, off=1)],
        "manifest": None, "options": {},
    }

    g1a = _c("sc05a", "e900009", 10, 7, extra={"transaction_group": "G1", "group_total": 100}, off=0)
    g1b = _c("sc05b", "e900010", 20, 8, extra={"transaction_group": "G1", "group_total": 100}, off=1)
    g2 = _c("sc05c", "e900011", 300, 9, extra={"transaction_group": "G2", "group_total": 300}, off=2)
    s["dataset_level_integrity_violation"] = {
        "description": "Group G1 unbalanced (10+20 != 100); G2 balanced; no partial G1 publication.",
        "cases": [g1a, g1b, g2], "manifest": None, "options": {},
    }

    s["mixed_valid_invalid"] = {
        "description": "Mixture of valid, structural and semantic violations.",
        "cases": [
            _c("sc06a", "e900012", 100, 7, off=0),
            _c("sc06b", "e900013", -1, 8, off=1),
            dict(_c("sc06c", "e900014", 0, 9, off=2), payload={"event_id": "e900014", "customer_id": 9}),
            dict(_c("sc06d", "e900015", 0, 10, off=3), payload={"event_id": "e900015", "customer_id": 10, "amount_cents": "x"}),
            _c("sc06e", "e900016", 200, 101, off=4),
        ], "manifest": None, "options": {},
    }

    s["corrected_event_replay"] = {
        "description": "Initial event then corrected event with higher correction version.",
        "cases": [_c("sc07a", "e900017", 100, 7, version=0, off=0),
                  _c("sc07b", "e900017", 175, 7, version=1, off=1)],
        "manifest": None, "options": {"replay": True},
    }

    s["repeated_replay"] = {
        "description": "Identical corrected event delivered three times; idempotency required.",
        "cases": [_c("sc08a", "e900018", 100, 7, version=0, off=0),
                  _c("sc08b", "e900018", 250, 7, version=1, off=1),
                  _c("sc08c", "e900018", 250, 7, version=1, off=2),
                  _c("sc08d", "e900018", 250, 7, version=1, off=3)],
        "manifest": None, "options": {"replay": True},
    }

    s["delayed_publication"] = {
        "description": "Visibility released only after reconciliation; delay injected.",
        "cases": [_c("sc09a", "e900019", 100, 7, off=0),
                  _c("sc09b", "e900020", 200, 8, off=1)],
        "manifest": None, "options": {"visibility_delay_ms": 200},
    }

    s["failure_between_persistent_and_serving_writes"] = {
        "description": "Serving write fails after Silver commit; reconciliation repairs and gates visibility.",
        "cases": [_c("sc10a", "e900021", 100, 7, off=0),
                  _c("sc10b", "e900022", 200, 8, off=1)],
        "manifest": None, "options": {"serving_write_failure": True},
    }
    return s


def persist_scenario_workloads(base):
    """Write scenario inputs as JSONL; return path map. No oracle is written here."""
    out = {}
    for name, spec in generate_scenarios().items():
        d = Path(base) / name
        d.mkdir(parents=True, exist_ok=True)
        write_jsonl(d / "inputs.jsonl", spec["cases"])
        write_json(d / "scenario_meta.json", {
            "name": name, "description": spec["description"],
            "options": spec["options"], "case_count": len(spec["cases"]),
        })
        out[name] = str(d)
    return out
