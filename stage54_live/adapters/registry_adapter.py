"""SM-02: real Confluent Schema Registry compatibility checks on an isolated subject."""
import json
import time

import requests

from config import ENV, host_port, monotonic_s
from . import result, guard

BASE = f"http://127.0.0.1:{host_port('SCHEMA_REGISTRY_HOST_PORT')}"
HEADERS = {"Content-Type": "application/vnd.schemaregistry.v1+json"}


def _avro(fields):
    return json.dumps({"type": "record", "name": "Stage54aEvent", "fields": fields})


V1 = _avro([
    {"name": "event_id", "type": "string"},
    {"name": "customer_id", "type": "int"},
    {"name": "amount_cents", "type": "long"},
])
COMPATIBLE = _avro([
    {"name": "event_id", "type": "string"},
    {"name": "customer_id", "type": "int"},
    {"name": "amount_cents", "type": "long"},
    {"name": "city", "type": "string", "default": ""},
])
INCOMPATIBLE = _avro([
    {"name": "event_id", "type": "string"},
    {"name": "customer_id", "type": "int"},
    {"name": "amount_cents", "type": "string"},
])


def check(rid):
    t0 = time.perf_counter_ns()
    subject = f"stage54a.{rid}.value"
    def _run():
        cfg = requests.get(f"{BASE}/config", timeout=10)
        cfg.raise_for_status()
        compatibility = cfg.json().get("compatibilityLevel")
        reg = requests.post(f"{BASE}/subjects/{subject}/versions",
                            headers=HEADERS,
                            data=json.dumps({"schema": V1, "schemaType": "AVRO"}), timeout=15)
        reg.raise_for_status()
        version_id = reg.json().get("id")
        good = requests.post(f"{BASE}/compatibility/subjects/{subject}/versions/latest",
                             headers=HEADERS,
                             data=json.dumps({"schema": COMPATIBLE, "schemaType": "AVRO"}), timeout=15)
        good.raise_for_status()
        compat_ok = bool(good.json().get("is_compatible"))
        bad = requests.post(f"{BASE}/compatibility/subjects/{subject}/versions/latest",
                            headers=HEADERS,
                            data=json.dumps({"schema": INCOMPATIBLE, "schemaType": "AVRO"}), timeout=15)
        if bad.status_code == 200:
            compat_bad = bool(bad.json().get("is_compatible"))
        elif bad.status_code in (409, 422):
            compat_bad = False
        else:
            bad.raise_for_status()
            compat_bad = None
        deleted = requests.delete(f"{BASE}/subjects/{subject}", timeout=15)
        ok = (compatibility == "BACKWARD" and reg.status_code == 200 and
              compat_ok is True and compat_bad is False)
        return result("SM-02", "passed" if ok else "failed", {
            "registry": "confluent_schema_registry",
            "endpoint": BASE,
            "subject": subject,
            "global_compatibility": compatibility,
            "registered_schema_id": version_id,
            "compatible_evolution_is_compatible": compat_ok,
            "incompatible_evolution_is_compatible": compat_bad,
            "cleanup_delete_status": deleted.status_code,
            "note": "The deployed Confluent registry was used directly; no Apicurio component was introduced.",
        }, error=None if ok else f"compat={compatibility} good={compat_ok} bad={compat_bad}", t0=t0)
    return guard("SM-02", _run, t0)
