"""Kafka Connect JsonConverter (schemas.enable=true) wire envelope.

This reproduces the serialization *mechanism* of the deployed Debezium
connector using isolated synthetic payloads. It does not connect to Kafka.
"""
import json

from common import sha256_text

CONNECT_SCHEMA = {
    "type": "struct",
    "name": "contract_stage53b.CustomerEvent",
    "fields": [
        {"field": "event_id", "type": "string"},
        {"field": "customer_id", "type": "int32"},
        {"field": "amount_cents", "type": "int64"},
    ],
}


def encode(payload, schema=None):
    """Return the JSON string that Kafka Connect would place in the value."""
    obj = {"schema": schema if schema is not None else CONNECT_SCHEMA, "payload": payload}
    return json.dumps(obj, sort_keys=True, separators=(",", ":"))


def decode(wire_text):
    """Mandatory decoding constraints only (configuration C0).

    Returns (payload, schema, error). This is deliberately permissive about
    field types and presence: missing/ill-typed fields are not decoding errors,
    matching Spark `from_json` behaviour in the existing architecture.
    """
    try:
        obj = json.loads(wire_text)
    except (ValueError, TypeError) as exc:
        return None, None, f"DECODE_001:invalid_json:{type(exc).__name__}"
    if not isinstance(obj, dict):
        return None, None, "DECODE_002:envelope_not_object"
    if "schema" not in obj or "payload" not in obj:
        return None, None, "DECODE_003:missing_schema_or_payload"
    if not isinstance(obj["schema"], dict):
        return None, None, "DECODE_004:schema_not_object"
    if not isinstance(obj["payload"], dict):
        return None, None, "DECODE_005:payload_not_object"
    return obj["payload"], obj["schema"], None


def schema_signature(schema):
    """Stable signature used for compatibility checks against the contract."""
    return sha256_text(json.dumps(schema, sort_keys=True, separators=(",", ":")))
