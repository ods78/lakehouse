"""Independent expected-outcome oracle for Stage 5.4.B.

Derived from how the synthetic workloads were constructed. This module is never
imported by the Spark job, the contract engine, or any adapter; it is used only
by the comparison step after service operations have completed.
"""
from common import write_json
from pathlib import Path

BASE = Path(__file__).resolve().parent


def _ids(prefix, n):
    return [f"{prefix}{i:02d}" for i in range(n)]


def diagnostic_expected():
    valid = [f"d{i:03d}" for i in range(11)]
    missing = _ids("dm", 6)
    wrong = _ids("dw", 6)
    negative = _ids("dn", 6)
    unknown = _ids("du", 6)
    group_bad = ["dgrpA", "dgrpB"]
    group_good = ["dgrpC"]
    dup_loser, dup_winner = "ddupA", "ddupB"
    out = {}
    out["C0"] = {
        "accepted": valid + missing + wrong + negative + unknown + [dup_loser, dup_winner] + group_bad + group_good,
        "quarantined": [], "superseded": [], "batch_rejected": False,
        "multiplicity": {"e900101": 2},
        "note": "Decoding only: no validation, no deduplication, all decoded events published.",
    }
    out["C1"] = {
        "accepted": valid + negative + unknown + group_bad + group_good + [dup_winner],
        "quarantined": missing + wrong, "superseded": [dup_loser], "batch_rejected": False,
        "multiplicity": {},
        "note": "Structural only; semantic and dataset failures are not validated; identity dedup still applies.",
    }
    out["C2"] = {
        "accepted": valid + group_good + [dup_winner],
        "quarantined": missing + wrong + negative + unknown + group_bad + [dup_loser],
        "superseded": [], "batch_rejected": False, "multiplicity": {},
        "note": "Structural + semantic + dataset integrity; pre-publication quarantine.",
    }
    return out


def integrity_expected():
    independent = [f"i{i:02d}" for i in range(5)]
    group_bad = ["igrpA", "igrpB"]
    group_good = ["igrpC"]
    invalid = ["inegA", "inegB"]
    return {
        "Q0": {
            "accepted": [], "quarantined": independent + group_bad + group_good + invalid,
            "superseded": [], "batch_rejected": True, "multiplicity": {},
            "note": "Any invalid record or dataset failure rejects the whole batch; no individual classification of valid rows.",
        },
        "Q1": {
            "accepted": independent + group_good, "quarantined": group_bad + invalid,
            "superseded": [], "batch_rejected": False, "multiplicity": {},
            "note": "Selective quarantine only where integrity requirements permit partial acceptance; dependent G1 is atomic.",
        },
    }


def replay_expected():
    return {
        "final_values": {
            "e900301": 150, "e900302": 250, "e900303": 350,
            "e900304": 200, "e900306": 400,
        },
        "multiplicity": {k: 1 for k in ("e900301", "e900302", "e900303", "e900304", "e900306")},
        "phase_cases": {
            "initial": ["r01", "r02", "r03", "r04", "r05", "r06"],
            "corrections": ["r01", "r02", "r03", "r04", "r05", "r06", "r11", "r12", "r13", "r14", "r15", "r16"],
            "out_of_order": ["r01", "r02", "r03", "r04", "r05", "r06", "r11", "r12", "r13", "r14", "r15", "r16", "r21"],
            "invalid_correction": ["r01", "r02", "r03", "r04", "r05", "r06", "r11", "r12", "r13", "r14", "r15", "r16", "r21", "r31"],
        },
        "phase_final_values": {
            "initial": {"e900301": 100, "e900304": 200, "e900306": 300},
            "corrections": {"e900301": 150, "e900302": 250, "e900303": 350, "e900304": 200, "e900306": 400},
            "out_of_order": {"e900301": 150, "e900302": 250, "e900303": 350, "e900304": 200, "e900306": 400},
            "invalid_correction": {"e900301": 150, "e900302": 250, "e900303": 350, "e900304": 200, "e900306": 400},
        },
        "phase_expected_states": {
            "initial": {"r01": "accepted", "r02": "quarantined", "r03": "quarantined",
                        "r04": "accepted", "r05": "quarantined", "r06": "accepted"},
        },
        "never_published": ["e900305"],
        "replay_decisions": {
            "r01": "superseded_by_correction", "r02": "rejected_invalid",
            "r03": "rejected_invalid", "r04": "accepted",
            "r05": "rejected_invalid", "r06": "superseded_by_correction",
            "r11": "accepted_correction", "r12": "accepted_correction", "r13": "accepted_correction",
            "r14": "rejected_invalid", "r15": "accepted_correction",
            "r16": "ignored_idempotent", "r21": "ignored_out_of_order",
            "r31": "rejected_invalid",
        },
        "note": "Expected outcomes derived from construction, not from any runtime output.",
    }


def write_oracles():
    doc = {
        "independent": True,
        "predeclared_before_execution": True,
        "diagnostic": diagnostic_expected(),
        "integrity": integrity_expected(),
        "replay": replay_expected(),
    }
    path = BASE / "oracle" / "live_stage54b_oracle.json"
    path.parent.mkdir(parents=True, exist_ok=True)
    write_json(path, doc)
    return path


if __name__ == "__main__":
    print(write_oracles())
