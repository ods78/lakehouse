"""Independent expected outcomes derived from workload construction."""
from collections import Counter, defaultdict
from decimal import Decimal
from pathlib import Path

from common import write_json

from workloads import dim_rows, interop_rows, pub_cases

BASE = Path(__file__).resolve().parent


def _norm_state(rows, state):
    out = []
    for r in rows:
        d = dict(r)
        if state == "v2":
            d["extra"] = "e"
        if state == "v3":
            d["extra"] = "e"
            if d["id"] == 1:
                d["amount"] = "99.99"
            if d["id"] == 11:
                continue
        out.append(d)
    return out


def _expected(rows, state):
    s = _norm_state(rows, state)
    dims = {d["grp"]: d["label"] for d in dim_rows()}
    grouped = defaultdict(lambda: [Decimal("0"), 0])
    for r in s:
        grouped[r["grp"]][0] += Decimal(r["amount"])
        grouped[r["grp"]][1] += 1
    return {
        "IT-01_full": sorted([[r["id"], r["grp"], r["amount"], r["qty"], r["note"]] +
                              ([r["extra"]] if "extra" in r else []) for r in s],
                             key=lambda x: (x[0], str(x[4]))),
        "IT-03_grouped": sorted([[g, str(v[0]), v[1]] for g, v in grouped.items()]),
        "IT-04_join": sorted([[r["id"], r["grp"], dims[r["grp"]]] for r in s], key=lambda x: x[0]),
        "IT-05_nulls": sum(1 for r in s if r["note"] is None),
        "IT-06_decimal": str(sum((Decimal(r["amount"]) * r["qty"] for r in s), Decimal("0"))),
        "IT-07_distinct": {"distinct_ids": len({r["id"] for r in s}),
                           "multiplicity": dict(sorted(Counter(r["id"] for r in s).items()))},
        "IT-08_extra": sorted([[r["id"], r.get("extra", "e")] for r in s]),
        "IT-09_update": str(next(r["amount"] for r in s if r["id"] == 1)),
        "IT-10_delete": 11 not in {r["id"] for r in s},
    }


def expected():
    rows = interop_rows()
    return {
        "independent": True, "predeclared_before_execution": True,
        "interop": {"v1": _expected(rows, "v1"), "v2": _expected(rows, "v2"), "v3": _expected(rows, "v3")},
        "publication_supplement": {
            "REP-01_mismatched_recovery": "repaired_then_recovered_after_recheck",
            "REP-02_obsolete_recovery": "rejected",
            "REP-03_provenance": {"partitions": [0, 1], "require_two_partitions": True, "note": "min/max recorded from actual Kafka offsets per partition"},
            "REP-04_rec06": {"validated_interface_generations": ["g1"], "unpublished_generation_absent": "g0"},
            "REP-05_reader_scoring": "complete_state_match",
        },
        "retention_reconstruction": {
            "expected_rows": pub_cases("rt", 5), "count": 5,
            "multiplicity": {c["event_id"]: 1 for c in pub_cases("rt", 5)},
        },
    }


def write_oracle():
    p = BASE / "oracle" / "stage54d_oracle.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    write_json(p, expected())
    return p
