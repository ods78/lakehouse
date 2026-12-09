"""Deterministic synthetic workloads for Stage 5.4.B live contract validation.

No oracle labels are used here. Only inputs are produced.
"""


def _case(cid, eid, amount=100, customer=7, version=0, extra=None):
    payload = {"case_id": cid, "event_id": eid, "customer_id": customer,
               "amount_cents": amount, "correction_version": version}
    if extra:
        payload.update(extra)
    return payload


def diagnostic_cases():
    """40 cases spanning structural, semantic, identity and group integrity."""
    c = []
    for i in range(11):
        c.append(_case(f"d{i:03d}", f"e{i + 1:06d}", amount=100 + i, customer=(i % 100) + 1))
    for i in range(6):
        p = _case(f"dm{i:02d}", f"e{12 + i:06d}", amount=100, customer=10)
        p.pop("amount_cents")
        c.append(p)
    for i in range(6):
        c.append(_case(f"dw{i:02d}", f"e{18 + i:06d}", amount="not-an-integer", customer=20))
    for i in range(6):
        c.append(_case(f"dn{i:02d}", f"e{24 + i:06d}", amount=-1, customer=30))
    for i in range(6):
        c.append(_case(f"du{i:02d}", f"e{30 + i:06d}", amount=100, customer=101))
    c.append(_case("ddupA", "e900101", amount=100, customer=40, extra={"identity_tag": "conflict"}))
    c.append(_case("ddupB", "e900101", amount=150, customer=40, extra={"identity_tag": "conflict"}))
    c.append(_case("dgrpA", "e900102", amount=10, customer=50, extra={"transaction_group": "G1", "group_total": 100}))
    c.append(_case("dgrpB", "e900103", amount=20, customer=51, extra={"transaction_group": "G1", "group_total": 100}))
    c.append(_case("dgrpC", "e900104", amount=300, customer=52, extra={"transaction_group": "G2", "group_total": 300}))
    assert len(c) == 40, len(c)
    return c


def integrity_cases():
    """10 cases for Q0 whole-batch rejection vs Q1 selective quarantine."""
    c = [_case(f"i{i:02d}", f"e{200 + i:06d}", amount=100 + i, customer=i + 1) for i in range(5)]
    c.append(_case("igrpA", "e900201", amount=10, customer=60, extra={"transaction_group": "G1", "group_total": 100}))
    c.append(_case("igrpB", "e900202", amount=20, customer=61, extra={"transaction_group": "G1", "group_total": 100}))
    c.append(_case("igrpC", "e900203", amount=300, customer=62, extra={"transaction_group": "G2", "group_total": 300}))
    c.append(_case("inegA", "e900204", amount=-5, customer=63))
    c.append(_case("inegB", "e900205", amount=-9, customer=64))
    assert len(c) == 10
    return c


REPLAY_PHASES = {
    "initial": [
        _case("r01", "e900301", amount=100, customer=1),
        _case("r02", "e900302", amount=-1, customer=2),
        _case("r03", "e900303", amount=100, customer=101),
        _case("r04", "e900304", amount=200, customer=4),
        _case("r05", "e900305", amount=-5, customer=5),
        _case("r06", "e900306", amount=300, customer=6),
    ],
    "corrections": [
        _case("r11", "e900301", amount=150, customer=1, version=1),
        _case("r12", "e900302", amount=250, customer=2, version=1),
        _case("r13", "e900303", amount=350, customer=3, version=1),
        _case("r14", "e900305", amount=-5, customer=5, version=1),
        _case("r15", "e900306", amount=400, customer=6, version=1),
        _case("r16", "e900301", amount=150, customer=1, version=1),  # identical repeat
    ],
    "out_of_order": [
        _case("r21", "e900306", amount=300, customer=6, version=0),
    ],
    "invalid_correction": [
        _case("r31", "e900305", amount=-9, customer=5, version=2),
    ],
}


def replay_phase(phase):
    return list(REPLAY_PHASES[phase])


def all_cases_for(group):
    if group == "diagnostic":
        return diagnostic_cases()
    if group == "integrity":
        return integrity_cases()
    if group == "replay":
        out = []
        for phase in ("initial", "corrections", "out_of_order", "invalid_correction"):
            out.extend(REPLAY_PHASES[phase])
        return out
    raise ValueError(group)
