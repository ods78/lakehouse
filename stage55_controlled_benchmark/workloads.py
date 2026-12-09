"""Canonical SQL for W1-W5 per engine and configuration, plus normalization.

Every engine-specific statement implements the same logical operation.  The
normalizer converts Decimal/float/int/date values into the oracle's canonical
representation so comparisons are value-based, not row-count-based.
"""
import hashlib
import json
from decimal import Decimal

from config import RECENT_START

B = f"DATE '{RECENT_START}'"


def _ch_date():
    return f"toDate('{RECENT_START}')"


def _money(value):
    if value is None:
        return None
    if isinstance(value, Decimal):
        return format(value, ".2f")
    if isinstance(value, (int, float)):
        return format(Decimal(str(value)), ".2f")
    text = str(value)
    try:
        return format(Decimal(text), ".2f")
    except Exception:  # noqa: BLE001
        return text


def normalize(cls, rows):
    out = []
    for row in rows:
        row = list(row)
        if cls == "W1":
            out.append([int(row[0]), int(row[1]), int(row[2]), _money(row[3]), int(row[4])])
        elif cls == "W2":
            out.append([int(row[0]), int(row[1]), _money(row[2]), int(row[3])])
        elif cls in ("W3", "W4"):
            out.append([str(row[0]), str(row[1]), int(row[2]), _money(row[3]), int(row[4])])
        elif cls == "W5":
            out.append([str(row[0]), _money(row[1]), _money(row[2]), int(row[3]),
                        int(row[4]), int(row[5])])
        else:
            raise ValueError(cls)
    out.sort()
    return out


def fingerprint(cls, rows):
    canon = normalize(cls, rows)
    return hashlib.sha256(json.dumps(canon, separators=(",", ":")).encode()).hexdigest()


# ---------------------------------------------------------------------------
# ClickHouse
# ---------------------------------------------------------------------------
def ch_sql(db, cls, fact_table="lineorder", recent_only=False, cold_only=False):
    if cls == "W3":
        recent_only = True
    elif cls == "W4":
        cold_only = True
    if recent_only:
        cond = f"f.lo_orderdate >= {_ch_date()}"
    elif cold_only:
        cond = f"f.lo_orderdate < {_ch_date()}"
    else:
        cond = None
    fact = f"{db}.{fact_table}"
    if cls == "W1":
        return (f"SELECT lo_year, lo_discount, count() AS orders, toString(sum(lo_price)) AS revenue, "
                f"sum(lo_quantity) AS units FROM {fact} "
                f"WHERE lo_orderdate >= {_ch_date()} "
                f"GROUP BY lo_year, lo_discount ORDER BY lo_year, lo_discount")
    if cls == "W2":
        return (f"SELECT lo_year, count() AS orders, toString(sum(lo_price)) AS revenue, "
                f"sum(lo_quantity) AS units FROM {fact} "
                f"WHERE lo_orderdate < {_ch_date()} GROUP BY lo_year ORDER BY lo_year")
    if cls in ("W3", "W4"):
        where = f"WHERE {cond}" if cond else ""
        return (f"SELECT c.c_region, p.p_category, count() AS orders, toString(sum(f.lo_price)) AS revenue, "
                f"sum(f.lo_quantity) AS units FROM {fact} f "
                f"INNER JOIN {db}.customer c ON f.lo_custkey = c.c_id "
                f"INNER JOIN {db}.product p ON f.lo_prodkey = p.p_id {where} "
                f"GROUP BY c.c_region, p.p_category ORDER BY c.c_region, p.p_category")
    if cls == "W5":
        where = f"WHERE {cond}" if cond else ""
        return (f"SELECT c.c_region, "
                f"toString(sumIf(f.lo_price, f.lo_orderdate >= {_ch_date()})) AS recent_revenue, "
                f"toString(sumIf(f.lo_price, f.lo_orderdate < {_ch_date()})) AS historical_revenue, "
                f"count() AS total_orders, "
                f"countIf(f.lo_orderdate >= {_ch_date()}) AS recent_orders, "
                f"countIf(f.lo_orderdate < {_ch_date()}) AS historical_orders "
                f"FROM {fact} f INNER JOIN {db}.customer c ON f.lo_custkey = c.c_id {where} "
                f"GROUP BY c.c_region ORDER BY c.c_region")
    raise ValueError(cls)


def ch_hot_w5(db):
    return (f"SELECT c.c_region, toString(sum(f.lo_price)) AS recent_revenue, count() AS recent_orders "
            f"FROM {db}.fact_recent f INNER JOIN {db}.customer c ON f.lo_custkey = c.c_id "
            f"GROUP BY c.c_region ORDER BY c.c_region")


def ch_cold_w5(db):
    return (f"SELECT c.c_region, toString(sum(f.lo_price)) AS historical_revenue, count() AS historical_orders "
            f"FROM {db}.lineorder f INNER JOIN {db}.customer c ON f.lo_custkey = c.c_id "
            f"WHERE f.lo_orderdate < {_ch_date()} GROUP BY c.c_region ORDER BY c.c_region")


# ---------------------------------------------------------------------------
# Trino over Iceberg
# ---------------------------------------------------------------------------
def trino_sql(ns, cls, recent_only=False, cold_only=False, hot_w5=False):
    if hot_w5:
        return (f"SELECT c.c_region, CAST(sum(f.lo_price) AS VARCHAR) AS recent_revenue, "
                f"count(*) AS recent_orders FROM lakehouse.{ns}.lineorder f "
                f"INNER JOIN lakehouse.{ns}.customer c ON f.lo_custkey = c.c_id "
                f"WHERE f.lo_orderdate >= {B} GROUP BY c.c_region ORDER BY c.c_region")
    if recent_only:
        cond = f"WHERE f.lo_orderdate >= {B}"
    elif cold_only:
        cond = f"WHERE f.lo_orderdate < {B}"
    else:
        cond = ""
    if cls == "W1":
        return (f"SELECT lo_year, lo_discount, count(*) AS orders, "
                f"CAST(sum(lo_price) AS VARCHAR) AS revenue, sum(lo_quantity) AS units "
                f"FROM lakehouse.{ns}.lineorder WHERE lo_orderdate >= {B} "
                f"GROUP BY lo_year, lo_discount ORDER BY lo_year, lo_discount")
    if cls == "W2":
        return (f"SELECT lo_year, count(*) AS orders, CAST(sum(lo_price) AS VARCHAR) AS revenue, "
                f"sum(lo_quantity) AS units FROM lakehouse.{ns}.lineorder "
                f"WHERE lo_orderdate < {B} GROUP BY lo_year ORDER BY lo_year")
    if cls in ("W3", "W4"):
        inner = "WHERE f.lo_orderdate >= " + B if cls == "W3" else "WHERE f.lo_orderdate < " + B
        return (f"SELECT c.c_region, p.p_category, count(*) AS orders, "
                f"CAST(sum(f.lo_price) AS VARCHAR) AS revenue, sum(f.lo_quantity) AS units "
                f"FROM lakehouse.{ns}.lineorder f "
                f"INNER JOIN lakehouse.{ns}.customer c ON f.lo_custkey = c.c_id "
                f"INNER JOIN lakehouse.{ns}.product p ON f.lo_prodkey = p.p_id {inner} "
                f"GROUP BY c.c_region, p.p_category ORDER BY c.c_region, p.p_category")
    if cls == "W5":
        prefix = ""
        if cold_only:
            prefix = f"WHERE f.lo_orderdate < {B} "
        return (f"SELECT c.c_region, "
                f"CAST(sum(CASE WHEN f.lo_orderdate >= {B} THEN f.lo_price "
                f"ELSE CAST(0 AS DECIMAL(12,2)) END) AS VARCHAR) AS recent_revenue, "
                f"CAST(sum(CASE WHEN f.lo_orderdate < {B} THEN f.lo_price "
                f"ELSE CAST(0 AS DECIMAL(12,2)) END) AS VARCHAR) AS historical_revenue, "
                f"count(*) AS total_orders, "
                f"count(CASE WHEN f.lo_orderdate >= {B} THEN 1 END) AS recent_orders, "
                f"count(CASE WHEN f.lo_orderdate < {B} THEN 1 END) AS historical_orders "
                f"FROM lakehouse.{ns}.lineorder f "
                f"INNER JOIN lakehouse.{ns}.customer c ON f.lo_custkey = c.c_id {prefix}"
                f"GROUP BY c.c_region ORDER BY c.c_region")
    raise ValueError(cls)


def trino_cold_w5(ns):
    return (f"SELECT c.c_region, CAST(sum(f.lo_price) AS VARCHAR) AS historical_revenue, "
            f"count(*) AS historical_orders FROM lakehouse.{ns}.lineorder f "
            f"INNER JOIN lakehouse.{ns}.customer c ON f.lo_custkey = c.c_id "
            f"WHERE f.lo_orderdate < {B} GROUP BY c.c_region ORDER BY c.c_region")


def merge_w5(hot_rows, cold_rows):
    """Merge disjoint hot/cold W5 aggregates.  Predicates are strictly disjoint."""
    merged = {}
    for row in hot_rows:
        region = str(row[0])
        merged.setdefault(region, {"recent": Decimal("0.00"), "hist": Decimal("0.00"),
                                   "recent_n": 0, "hist_n": 0})
        merged[region]["recent"] = Decimal(str(row[1]))
        merged[region]["recent_n"] = int(row[2])
    for row in cold_rows:
        region = str(row[0])
        merged.setdefault(region, {"recent": Decimal("0.00"), "hist": Decimal("0.00"),
                                   "recent_n": 0, "hist_n": 0})
        merged[region]["hist"] = Decimal(str(row[1]))
        merged[region]["hist_n"] = int(row[2])
    out = []
    for region in sorted(merged):
        v = merged[region]
        out.append([region, v["recent"], v["hist"], v["recent_n"] + v["hist_n"],
                    v["recent_n"], v["hist_n"]])
    return out
