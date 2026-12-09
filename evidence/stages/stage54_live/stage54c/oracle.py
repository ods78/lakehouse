"""Independent predeclared expected outcomes; never read by implementations."""
from pathlib import Path

from common import write_json

BASE = Path(__file__).resolve().parent


def expected():
    def rec(final_gen, published_rows, blocked=False, intermediate=None):
        return {"final_generation": final_gen, "published_event_count": published_rows,
                "blocked": blocked, "intermediate": intermediate or {}}
    return {
        "independent": True, "predeclared_before_execution": True,
        "REC-01": rec("g2", 6, intermediate={"normal_publication": True}),
        "REC-02": rec("g1", 6, blocked=True,
                      intermediate={"no_iceberg_commit_for_g2": True, "previous_generation_retained": True}),
        "REC-03": rec("g2", 6, intermediate={"iceberg_committed_before_failure": True,
                                             "serving_not_written_before_failure": True,
                                             "previous_generation_retained": True}),
        "REC-04": rec("g2", 6, intermediate={"partial_staging_not_exposed": True,
                                             "previous_generation_retained": True}),
        "REC-05": rec("g2", 6, intermediate={"serving_staged_not_visible": True,
                                             "previous_generation_retained": True}),
        "REC-06": rec("g1", 6, blocked=True,
                      intermediate={"obsolete_writer_rejected": True, "previous_generation_retained": True}),
        "REC-07": rec("g2", 6, intermediate={"repeated_recovery_idempotent": True,
                                             "no_duplicate_effects": True}),
        "DSET_003": {
            "valid": {"blocked": False, "accepted": ["d3v0", "d3v1"], "final_values": {"e930001": 100, "e930002": 200}},
            "invalid": {"blocked": True, "accepted": [], "final_values": {}},
            "corrected": {"blocked": False, "accepted": ["d3c1", "d3c2"], "final_values": {"e930005": 250, "e930006": 200}},
            "unsafe_partial": {"blocked": True, "accepted": [], "final_values": {},
                               "note": "Whole batch must be blocked; no subset may be published."},
        },
        "RET-01": {"decision": "remove", "serving_after": 0, "persistent_reconstructable": True},
        "RET-02": {"decision": "defer", "serving_after": 5, "persistent_reconstructable": None},
        "RET-03": {"decision": "defer", "serving_after": 5, "persistent_reconstructable": None},
        "RET-04": {"decision": "defer", "serving_after": 5, "persistent_reconstructable": None},
        "RET-05": {"decision": "defer", "serving_after": 5, "persistent_reconstructable": None},
        "RET-06": {"decision": "remove", "serving_after": 0, "persistent_reconstructable": True,
                   "reconstructed_rows": 5},
    }


def write_oracle():
    p = BASE / "oracle" / "stage54c_oracle.json"
    p.parent.mkdir(parents=True, exist_ok=True)
    write_json(p, expected())
    return p
