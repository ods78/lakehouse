"""Stage 5.4.D Spark job: isolated Iceberg tables, schema/state changes and SQL outputs."""
import json
import os
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType, StringType, StructField, StructType

from workloads import dim_rows, interop_rows

T0 = time.perf_counter_ns()
MODE = os.environ["S54D_MODE"]
NS = os.environ["S54D_NS"]
BUCKET = os.environ["S54D_BUCKET"]
RID = os.environ["S54D_RID"]
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

spark = (SparkSession.builder.appName(f"s54d-{RID}-{MODE}")
         .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
         .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
         .config("spark.sql.catalog.lakehouse.type", "rest")
         .config("spark.sql.catalog.lakehouse.uri", "http://iceberg-rest:8181")
         .config("spark.sql.catalog.lakehouse.warehouse", f"s3://{BUCKET}/warehouse/{NS}")
         .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
         .config("spark.sql.catalog.lakehouse.s3.endpoint", "http://ceph-rgw:8080")
         .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
         .config("spark.sql.catalog.lakehouse.s3.access-key-id", os.environ["S54D_KEY"])
         .config("spark.sql.catalog.lakehouse.s3.secret-access-key", os.environ["S54D_SECRET"])
         .config("spark.sql.catalog.lakehouse.client.region", "us-east-1")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())

schema = StructType([
    StructField("id", IntegerType()), StructField("grp", StringType()),
    StructField("amount", DecimalType(12, 2)), StructField("qty", IntegerType()),
    StructField("note", StringType()),
])
dim_schema = StructType([StructField("grp", StringType()), StructField("label", StringType())])
TBL = f"lakehouse.{NS}.events"
DIM = f"lakehouse.{NS}.dims"


def snapshot():
    rows = spark.sql(f"SELECT snapshot_id FROM {TBL}.snapshots").collect()
    return str(rows[-1][0]) if rows else None


def read_outputs(with_extra):
    extra = ", extra" if with_extra else ""
    q = {
        "IT-01_full": f"SELECT id, grp, CAST(amount AS STRING) amount, qty, note{extra} FROM {TBL} ORDER BY id",
        "IT-03_grouped": f"SELECT grp, CAST(SUM(amount) AS STRING) total, COUNT(*) n FROM {TBL} GROUP BY grp ORDER BY grp",
        "IT-04_join": f"SELECT e.id, e.grp, d.label FROM {TBL} e JOIN {DIM} d ON e.grp = d.grp ORDER BY e.id",
        "IT-05_nulls": f"SELECT COUNT(*) FROM {TBL} WHERE note IS NULL",
        "IT-06_decimal": f"SELECT CAST(SUM(amount * qty) AS STRING) FROM {TBL}",
        "IT-07_distinct": f"SELECT COUNT(DISTINCT id) FROM {TBL}",
        "IT-07_multiplicity": f"SELECT id, COUNT(*) n FROM {TBL} GROUP BY id ORDER BY id",
        "IT-09_update": f"SELECT CAST(amount AS STRING) FROM {TBL} WHERE id = 1",
        "IT-10_delete": f"SELECT COUNT(*) FROM {TBL} WHERE id = 11",
    }
    if with_extra:
        q["IT-08_extra"] = f"SELECT id, extra FROM {TBL} ORDER BY id"
    out = {}
    for k, sql in q.items():
        out[k] = [list(r) for r in spark.sql(sql).collect()]
    return out


if MODE == "create":
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{NS}")
    rows = [(r["id"], r["grp"], __import__("decimal").Decimal(r["amount"]), r["qty"], r["note"])
            for r in interop_rows()]
    spark.createDataFrame(rows, schema=schema).writeTo(TBL).using("iceberg").createOrReplace()
    spark.createDataFrame([(d["grp"], d["label"]) for d in dim_rows()], schema=dim_schema)\
        .writeTo(DIM).using("iceberg").createOrReplace()

elif MODE == "evolve":
    rows = [(r["id"], r["grp"], __import__("decimal").Decimal(r["amount"]), r["qty"], r["note"], "e")
            for r in interop_rows()]
    extra_schema = StructType(list(schema.fields) + [StructField("extra", StringType())])
    spark.createDataFrame(rows, schema=extra_schema).writeTo(TBL).using("iceberg").createOrReplace()

elif MODE == "mutate":
    spark.sql(f"UPDATE {TBL} SET amount = CAST('99.99' AS DECIMAL(12,2)) WHERE id = 1")
    spark.sql(f"DELETE FROM {TBL} WHERE id = 11")

elif MODE == "pub_view":
    gen = os.environ["S54D_VIEW_GEN"]
    cols = ("event_id STRING, case_id STRING, customer_id BIGINT, amount_cents BIGINT, "
            "correction_version BIGINT, contract_version STRING, publication_generation STRING, "
            "source_partition INT, source_offset BIGINT")
    rows = [list(r) for r in spark.sql(
        f"SELECT event_id, case_id, customer_id, amount_cents, correction_version, contract_version, "
        f"publication_generation, source_partition, source_offset FROM {TBL} "
        f"WHERE publication_generation = '{gen}' ORDER BY event_id").collect()]
    spark.createDataFrame(rows, schema=cols).writeTo(f"lakehouse.{NS}.events_published")\
        .using("iceberg").createOrReplace()

result = {
    "run_id": RID, "mode": MODE, "namespace": NS, "table": TBL,
    "snapshot_id": snapshot(),
    "outputs": ({} if MODE == "pub_view" else read_outputs(MODE in ("evolve", "mutate"))),
    "elapsed_s": (time.perf_counter_ns() - T0) / 1e9,
}
print("S54D_RESULT:" + json.dumps(result))
spark.stop()
