"""Spark job executed inside lakehouse-spark-master via spark-submit.

Reads real Kafka events from an isolated topic, applies the Stage 5.3.B
contract validation logic, commits validated rows to an isolated Iceberg table,
and verifies the commit through Iceberg snapshot metadata.

Credentials are supplied only as transient environment variables by the adapter.
"""
import json
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

sys.path.insert(0, "/tmp/stage54a_lib")
from contract import C2, Contract  # noqa: E402  (reused from contract_stage53b)

RID = os.environ["STAGE54A_RID"]
NS = os.environ["STAGE54A_NS"]
TOPIC = os.environ["STAGE54A_TOPIC"]
BUCKET = os.environ["STAGE54A_BUCKET"]
REGISTRY_URI = os.environ["STAGE54A_ICEBERG_URI"]
S3_ENDPOINT = os.environ["STAGE54A_S3_ENDPOINT"]
KEY = os.environ["STAGE54A_CEPH_KEY"]
SECRET = os.environ["STAGE54A_CEPH_SECRET"]

spark = (
    SparkSession.builder.appName(f"stage54a-{RID}")
    .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
    .config("spark.sql.catalog.lakehouse", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.lakehouse.type", "rest")
    .config("spark.sql.catalog.lakehouse.uri", REGISTRY_URI)
    .config("spark.sql.catalog.lakehouse.warehouse", f"s3://{BUCKET}/warehouse/{NS}")
    .config("spark.sql.catalog.lakehouse.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.sql.catalog.lakehouse.s3.endpoint", S3_ENDPOINT)
    .config("spark.sql.catalog.lakehouse.s3.path-style-access", "true")
    .config("spark.sql.catalog.lakehouse.s3.access-key-id", KEY)
    .config("spark.sql.catalog.lakehouse.s3.secret-access-key", SECRET)
    .config("spark.sql.catalog.lakehouse.client.region", "us-east-1")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)

contract = Contract()
schema = {"fields": [{"field": f["name"], "type": f["type"]}
                     for f in contract.spec["structural_schema"]["fields"]]}

raw = (spark.read.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", TOPIC)
       .option("startingOffsets", "earliest")
       .option("endingOffsets", "latest")
       .load())


def process(text):
    if text is None:
        return None
    try:
        payload = json.loads(text)
    except ValueError:
        return None
    violations, decision = contract.validate_record(payload, schema, C2)
    if decision != "valid":
        return None
    return (payload["event_id"], int(payload["customer_id"]),
            int(payload["amount_cents"]), payload.get("case_id", "unknown"))


valid_rdd = (raw.select(F.col("value").cast("string").alias("v")).rdd
             .map(lambda r: process(r["v"])).filter(lambda r: r is not None))
rows = spark.createDataFrame(valid_rdd,
                             schema=["event_id", "customer_id", "amount_cents", "case_id"])

spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lakehouse.{NS}")
rows.writeTo(f"lakehouse.{NS}.events").using("iceberg").createOrReplace()

count = spark.sql(f"SELECT count(*) AS c FROM lakehouse.{NS}.events").collect()[0]["c"]
snapshots = [(r["snapshot_id"], str(r["committed_at"]))
             for r in spark.sql(f"SELECT snapshot_id, committed_at FROM lakehouse.{NS}.events.snapshots").collect()]
sample = [(r["event_id"], r["customer_id"], r["amount_cents"])
          for r in spark.sql(f"SELECT event_id, customer_id, amount_cents FROM lakehouse.{NS}.events ORDER BY event_id LIMIT 5").collect()]

print("STAGE54A_RESULT:" + json.dumps({
    "namespace": NS, "table": f"lakehouse.{NS}.events",
    "kafka_topic": TOPIC, "committed_rows": count,
    "snapshot_count": len(snapshots), "snapshots": snapshots[:5],
    "sample_rows": sample,
}))
spark.stop()
