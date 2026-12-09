"""Deterministic synthetic interop dataset and supplement fixtures (no labels)."""
from decimal import Decimal


def interop_rows():
    data = [
        (1, "A", "10.50", 2, None),
        (2, "A", "20.25", 1, "note-a"),
        (2, "A", "20.25", 1, "note-a"),
        (3, "A", "5.00", 3, None),
        (4, "B", "100.10", 1, "note-b"),
        (5, "B", "0.00", 0, None),
        (6, "B", "7.75", 4, "note-b2"),
        (7, "C", "3.33", 2, None),
        (8, "C", "3.33", 2, None),
        (9, "C", "50.00", 1, "note-c"),
        (10, "D", "12.00", 1, "note-d"),
        (11, "D", "8.00", 1, None),
    ]
    return [{"id": i, "grp": g, "amount": a, "qty": q, "note": n}
            for i, g, a, q, n in data]


def dim_rows():
    return [{"grp": k, "label": v} for k, v in
            (("A", "Alpha"), ("B", "Beta"), ("C", "Gamma"), ("D", "Delta"))]


def pub_cases(tag, n=4):
    return [{"case_id": f"{tag}{i}", "event_id": f"e94{i+1:05d}",
             "customer_id": i + 1, "amount_cents": 100 + i, "correction_version": 0,
             "source_partition": i % 2, "source_offset": 10 + i} for i in range(n)]
