"""Deterministic synthetic workloads for Stage 5.4.C (no labels used)."""


def event(cid, eid, amount=100, customer=7, version=0, extra=None):
    p = {"case_id": cid, "event_id": eid, "customer_id": customer,
         "amount_cents": amount, "correction_version": version}
    if extra:
        p.update(extra)
    return p


def rec_cases(name):
    base = [event(f"{name[:5]}{i}", f"e{910000 + i:06d}", amount=100 + i,
                  customer=(i % 100) + 1) for i in range(6)]
    return base


def retention_cases():
    return [event(f"ret{i}", f"e{920000 + i:06d}", amount=200 + i, customer=i + 1) for i in range(5)]


def dset003_cases(kind):
    """Four DSET_003 workloads with independently known batch sums."""
    if kind == "valid":
        cases = [event("d3v0", "e930001", 100, 1), event("d3v1", "e930002", 200, 2)]
        return cases, {"declared_total_amount_cents": 300}
    if kind == "invalid":
        cases = [event("d3i0", "e930003", 100, 1), event("d3i1", "e930004", 200, 2)]
        return cases, {"declared_total_amount_cents": 999}
    if kind == "corrected":
        # produced in two phases; phase 2 correction changes 100 -> 250, total 450
        cases = [event("d3c0", "e930005", 100, 1),
                 event("d3c1", "e930006", 200, 2),
                 event("d3c2", "e930005", 250, 1, version=1)]
        return cases, {"declared_total_amount_cents": 450}
    if kind == "unsafe_partial":
        # mismatch; Q1-style selective publication must NOT publish a subset
        cases = [event("d3u0", "e930007", 100, 1), event("d3u1", "e930008", 200, 2)]
        return cases, {"declared_total_amount_cents": 999}
    raise ValueError(kind)
