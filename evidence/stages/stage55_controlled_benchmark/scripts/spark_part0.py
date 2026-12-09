"""Spark job: isolated additive Iceberg schema evolution (Part 0).

Modes:
  create  - create a small table with 5 original rows
  alter   - ALTER TABLE ... ADD COLUMN extra_note STRING (no replace)
  append  - append 3 new rows carrying the added attribute
  read    - read all rows plus snapshots and schema
"""
import json
import os
import sys
import time
from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql.types import (DecimalType, IntegerType, StringType, StructField,
                               StructType)

T0 = time.perf_counter_ns()
MODE = os.environ["S55_MODE"]
NS = os.environ["S55_NS"]
BUCKET = os.environ["S55_BUCKET"]

spark = (SparkSession.builder.appName(f"s55-p0-{MODE}")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.lakehouse.type", "rest")
         .config("spark.sql.catalog.lakehouse.uri", "http://iceberg-rest:8181")
         .config("spark.sql.catalog.lakehouse.warehouse", f"s3://{BUCKET}/warehouse/{NS}")
         .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
         .config("spark.sql.catalog.lakehouse.s3.endpoint", "http://ceph-rgw:8080")
         .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
         .config("spark.sql.catalog.lakehouse.s3.access-key-id", os.environ["S55_KEY"])
         .config("spark.sql.catalog.lakehouse.s3.secret-access-key", os.environ["S55_SECRET"])
         .config("spark.sql.catalog.lakehouse.client.region", "us-east-1")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())

TBL = f"lakehouse.{NS}.additive"
schema = StructType([
    StructField("id", IntegerType()), StructField("grp", StringType()),
    StructField("amount", DecimalType(12, 2)), StructField("qty", IntegerType()),
    StructField("note", StringType()),
])
rows = [(1, "A", Decimal("10.00"), 1, "n1"), (2, "A", Decimal("20.00"), 2, "n2"),
        (3, "B", Decimal("30.00"), 3, None), (4, "B", Decimal("40.00"), 4, "n4"),
        (5, "C", Decimal("50.00"), 5, "n5")]

out = {"mode": MODE, "namespace": NS, "table": TBL}
if MODE == "create":
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{NS}")
    spark.createDataFrame(rows, schema=schema).writeTo(TBL).using("iceberg").createOrReplace()
    out["rows_before"] = spark.table(TBL).count()
    out["schema_before"] = spark.table(TBL).schema.simpleString()
elif MODE == "alter":
    spark.sql(f"ALTER TABLE {TBL} ADD COLUMN extra_note STRING")
    out["schema_after"] = spark.table(TBL).schema.simpleString()
    out["rows_after_alter"] = spark.table(TBL).count()
    out["old_rows_after_alter"] = [list(r) for r in spark.sql(
        f"SELECT id, grp, CAST(amount AS STRING), qty, note, extra_note FROM {TBL} ORDER BY id").collect()]
elif MODE == "append":
    spark.sql(f"INSERT INTO {TBL} VALUES "
              "(6,'C',CAST(60.00 AS DECIMAL(12,2)),6,'n6','x6'),"
              "(7,'D',CAST(70.00 AS DECIMAL(12,2)),7,NULL,'x7'),"
              "(8,'D',CAST(80.00 AS DECIMAL(12,2)),8,'n8','x8')")
    out["rows_after_append"] = spark.table(TBL).count()
elif MODE == "read":
    out["all_rows"] = [list(r) for r in spark.sql(
        f"SELECT id, grp, CAST(amount AS STRING), qty, note, extra_note FROM {TBL} ORDER BY id").collect()]
    out["old_rows"] = [list(r) for r in spark.sql(
        f"SELECT id, extra_note FROM {TBL} WHERE id <= 5 ORDER BY id").collect()]
    out["new_rows"] = [list(r) for r in spark.sql(
        f"SELECT id, extra_note FROM {TBL} WHERE id > 5 ORDER BY id").collect()]
    out["schema"] = spark.table(TBL).schema.simpleString()
    out["snapshots"] = [{"snapshot_id": str(r[0]), "parent": str(r[1]), "operation": r[2]}
                        for r in spark.sql(
                            f"SELECT snapshot_id, parent_id, operation FROM {TBL}.snapshots "
                            f"ORDER BY committed_at").collect()]
    out["history"] = [{"snapshot_id": str(r[0]), "made_current_at": str(r[1])}
                      for r in spark.sql(
                          f"SELECT snapshot_id, made_current_at FROM {TBL}.history ORDER BY made_current_at").collect()]
else:
    raise SystemExit(f"unknown mode {MODE}")

out["elapsed_s"] = round((time.perf_counter_ns() - T0) / 1e9, 3)
print("S55_RESULT:" + json.dumps(out, default=str))
spark.stop()
