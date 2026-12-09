"""SM-03 / SM-04: real Spark processing and Iceberg commit with snapshot verification."""
import json
import subprocess
import time

from config import BASE, ENV, REPO, STAGE53B, docker_exec, monotonic_s
from . import result, guard

SPARK = "lakehouse-spark-master"
LIBDIR = "/tmp/stage54a_lib"
JOBPATH = "/tmp/stage54a_job.py"


def _cp(src, dst):
    cp = subprocess.run(["docker", "cp", str(src), f"{SPARK}:{dst}"],
                        capture_output=True, text=True, timeout=60)
    return cp.returncode


def run(rid, ns, topic, bucket, expected_valid_count):
    t0 = time.perf_counter_ns()
    def _run():
        subprocess.run(["docker", "exec", SPARK, "sh", "-c", f"mkdir -p {LIBDIR}"],
                       capture_output=True, timeout=30)
        copies = [
            _cp(STAGE53B / "contract.py", f"{LIBDIR}/contract.py"),
            _cp(STAGE53B / "common.py", f"{LIBDIR}/common.py"),
            _cp(STAGE53B / "contract_specification.json", f"{LIBDIR}/contract_specification.json"),
            _cp(BASE / "scripts" / "spark_job.py", JOBPATH),
        ]
        if any(c != 0 for c in copies):
            raise RuntimeError(f"docker cp failed: {copies}")
        env = {
            "STAGE54A_RID": rid, "STAGE54A_NS": ns, "STAGE54A_TOPIC": topic,
            "STAGE54A_BUCKET": bucket,
            "STAGE54A_ICEBERG_URI": "http://iceberg-rest:8181",
            "STAGE54A_S3_ENDPOINT": "http://ceph-rgw:8080",
            "STAGE54A_CEPH_KEY": ENV["CEPH_ACCESS_KEY_ID"],
            "STAGE54A_CEPH_SECRET": ENV["CEPH_SECRET_ACCESS_KEY"],
            "PYTHONPATH": LIBDIR,
        }
        out = docker_exec(SPARK, "/opt/spark/bin/spark-submit", "--master", "local[2]", JOBPATH,
                          env=env, timeout=600)
        marker = None
        for line in out["stdout"].splitlines():
            if line.startswith("STAGE54A_RESULT:"):
                marker = json.loads(line.split(":", 1)[1])
        if marker is None:
            tail = out["stderr"][-800:]
            raise RuntimeError(f"no Spark result marker; rc={out['returncode']}; stderr_tail={tail}")
        committed = marker["committed_rows"]
        snapshots = marker["snapshot_count"]
        expected_ok = committed == expected_valid_count
        sp = result("SM-03", "passed" if (out["returncode"] == 0 and expected_ok) else "failed", {
            "service": "spark", "operation": "spark-submit reading real Kafka topic and applying reused contract validation",
            "kafka_topic": topic, "spark_returncode": out["returncode"],
            "validated_rows_written": committed, "expected_valid_rows": expected_valid_count,
            "validation_logic_reused_from": "contract_stage53b/contract.py",
            "stdout_marker_present": True,
        }, error=None if expected_ok else f"committed={committed} expected={expected_valid_count}", t0=t0)
        ic = result("SM-04", "passed" if (snapshots >= 1 and expected_ok) else "failed", {
            "service": "iceberg_rest_catalog_via_spark",
            "table": marker["table"], "namespace": ns,
            "committed_rows": committed, "snapshot_count": snapshots,
            "snapshots": marker["snapshots"], "sample_rows": marker["sample_rows"],
            "verification": "SELECT count(*) and <table>.snapshots read back from the committed Iceberg table",
        }, error=None if (snapshots >= 1 and expected_ok) else f"snapshots={snapshots} committed={committed}", t0=t0)
        return [sp, ic]
    return guard("SM-03/SM-04", _run, t0)
