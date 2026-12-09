"""Spark job: load canonical CSV data into isolated Iceberg tables."""
import json
import os
import sys
import time

from pyspark.sql import SparkSession
from pyspark.sql.types import (DateType, DecimalType, IntegerType, LongType, StringType,
                               StructField, StructType)

T0 = time.perf_counter_ns()
NS = os.environ["S55_NS"]
SIZE = os.environ["S55_SIZE"]
BUCKET = os.environ["S55_BUCKET"]

spark = (SparkSession.builder.appName(f"s55-load-{NS}")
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
         .config("spark.sql.shuffle.partitions", "8").getOrCreate())

fact_schema = StructType([
    StructField("lo_orderkey", LongType()), StructField("lo_custkey", IntegerType()),
    StructField("lo_prodkey", IntegerType()), StructField("lo_orderdate", DateType()),
    StructField("lo_quantity", IntegerType()), StructField("lo_price", DecimalType(12, 2)),
    StructField("lo_discount", IntegerType()), StructField("lo_year", IntegerType()),
    StructField("lo_channel", StringType()),
])
cust_schema = StructType([
    StructField("c_id", IntegerType()), StructField("c_name", StringType()),
    StructField("c_region", StringType()), StructField("c_nation", StringType()),
    StructField("c_mktsegment", StringType()),
])
prod_schema = StructType([
    StructField("p_id", IntegerType()), StructField("p_name", StringType()),
    StructField("p_brand", StringType()), StructField("p_category", StringType()),
    StructField("p_size", IntegerType()),
])

spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{NS}")
loads = {}
for name, path, schema in [
    ("lineorder", f"/tmp/s55/fact_{SIZE}.csv", fact_schema),
    ("customer", "/tmp/s55/customer.csv", cust_schema),
    ("product", "/tmp/s55/product.csv", prod_schema),
]:
    t0 = time.perf_counter()
    df = spark.read.option("header", "true").schema(schema).csv(path)
    df.writeTo(f"lakehouse.{NS}.{name}").using("iceberg").createOrReplace()
    loads[name] = round(time.perf_counter() - t0, 3)

fact = spark.table(f"lakehouse.{NS}.lineorder")
cust = spark.table(f"lakehouse.{NS}.customer")
prod = spark.table(f"lakehouse.{NS}.product")
from pyspark.sql import functions as F  # noqa: E402
row = fact.agg(F.count("lo_orderkey").alias("n"), F.sum("lo_price").alias("price"),
               F.sum("lo_quantity").alias("qty")).collect()[0]
result = {
    "namespace": NS, "size": int(SIZE), "loads_s": loads,
    "counts": {"lineorder": int(row["n"]), "customer": cust.count(), "product": prod.count()},
    "fact_integrity": {"orderkey_count": int(row["n"]), "price_sum": str(row["price"]),
                       "quantity_sum": int(row["qty"])},
    "snapshots": [str(r[0]) for r in spark.sql(
        f"SELECT snapshot_id FROM lakehouse.{NS}.lineorder.snapshots ORDER BY committed_at").collect()],
    "elapsed_s": round((time.perf_counter_ns() - T0) / 1e9, 3),
}
print("S55_RESULT:" + json.dumps(result, default=str))
spark.stop()
