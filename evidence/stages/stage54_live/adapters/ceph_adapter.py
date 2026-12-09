"""SM-05: real Ceph RGW (S3) object persistence in an isolated bucket."""
import json
import time

import s3fs

from config import ENV, host_port, monotonic_s
from . import result, guard

ENDPOINT = f"http://127.0.0.1:{host_port('CEPH_RGW_HOST_PORT')}"


def fs():
    return s3fs.S3FileSystem(key=ENV["CEPH_ACCESS_KEY_ID"],
                             secret=ENV["CEPH_SECRET_ACCESS_KEY"],
                             client_kwargs={"endpoint_url": ENDPOINT}, anon=False)


def bucket_name(rid):
    return f"stage54a-{rid}".lower()


def ensure_bucket(rid):
    f = fs()
    b = bucket_name(rid)
    if not f.exists(b):
        f.mkdir(b)
    return b


def run(rid, cases):
    t0 = time.perf_counter_ns()
    def _run():
        f = fs()
        b = ensure_bucket(rid)
        key = f"{b}/smoke/event.json"
        payload = json.dumps({"cases": len(cases), "sample": cases[0]["payload"]}, sort_keys=True).encode("utf-8")
        with f.open(key, "wb") as out:
            out.write(payload)
        exists = f.exists(key)
        with f.open(key, "rb") as inp:
            readback = inp.read()
        size = f.info(key).get("size")
        f.rm(key)
        ok = exists and readback == payload
        return result("SM-05", "passed" if ok else "failed", {
            "service": "ceph_rgw_s3", "operation": "put -> exists -> get -> compare -> delete",
            "bucket": b, "key": key, "endpoint": ENDPOINT,
            "object_size_bytes": size, "bytes_match": readback == payload,
            "note": "The bucket is isolated to this run; no production bucket was modified.",
        }, error=None if ok else "readback mismatch or object missing", t0=t0)
    return guard("SM-05", _run, t0)
