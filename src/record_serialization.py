"""Reversible JSON-safe encoding for source records and Decimal values."""

import json
from decimal import Decimal, InvalidOperation

_FORMAT = "telecom-ops-record-v1"
_TEXT_PREFIX = "telecom-ops-record-v1:"


def _encode(value):
    if isinstance(value, Decimal):
        return {"kind": "decimal", "value": str(value)}
    if isinstance(value, dict):
        if not all(isinstance(key, str) for key in value):
            raise TypeError("Source record object keys must be strings")
        return {
            "kind": "object",
            "items": [[key, _encode(item)] for key, item in value.items()],
        }
    if isinstance(value, (list, tuple)):
        return {"kind": "array", "items": [_encode(item) for item in value]}
    if value is None or isinstance(value, (str, int, float, bool)):
        return {"kind": "scalar", "value": value}
    raise TypeError(f"Unsupported source value type: {type(value).__name__}")


def _decode(node):
    if not isinstance(node, dict):
        raise ValueError("Invalid encoded source record node")  # noqa: TRY004
    kind = node.get("kind")
    if kind == "decimal" and set(node) == {"kind", "value"}:
        try:
            return Decimal(node["value"])
        except (InvalidOperation, TypeError, ValueError) as exc:
            raise ValueError("Invalid encoded Decimal") from exc
    if kind == "object" and set(node) == {"kind", "items"}:
        items = node["items"]
        if not isinstance(items, list):
            raise ValueError("Invalid encoded object")
        result = {}
        for pair in items:
            if not isinstance(pair, list) or len(pair) != 2 or not isinstance(pair[0], str):
                raise ValueError("Invalid encoded object member")
            if pair[0] in result:
                raise ValueError("Duplicate encoded object key")
            result[pair[0]] = _decode(pair[1])
        return result
    if kind == "array" and set(node) == {"kind", "items"}:
        if not isinstance(node["items"], list):
            raise ValueError("Invalid encoded array")
        return [_decode(item) for item in node["items"]]
    if kind == "scalar" and set(node) == {"kind", "value"}:
        value = node["value"]
        if value is None or isinstance(value, (str, int, float, bool)):
            return value
    raise ValueError("Invalid encoded source record node")


def encode_record(record) -> str:
    envelope = record_jsonb_value(record)
    serialized = json.dumps(envelope, allow_nan=False, separators=(",", ":"))
    return f"{_TEXT_PREFIX}{serialized}"


def record_jsonb_value(record):
    return {"format": _FORMAT, "value": _encode(record)}


def decode_record(encoded):
    if isinstance(encoded, str):
        if not encoded.startswith(_TEXT_PREFIX):
            return json.loads(encoded)
        envelope = json.loads(encoded[len(_TEXT_PREFIX) :])
    else:
        envelope = encoded
    if (
        not isinstance(envelope, dict)
        or set(envelope) != {"format", "value"}
        or envelope.get("format") != _FORMAT
    ):
        return envelope
    return _decode(envelope["value"])
