"""Validation shared by the simulator and the Silver parser."""

import json
from datetime import datetime, timezone
from pathlib import Path

from jsonschema import Draft202012Validator


SCHEMA = json.loads((Path(__file__).resolve().parents[1] / "schemas/transaction-v1.json").read_text())
VALIDATOR = Draft202012Validator(SCHEMA)
FIELDS = tuple(SCHEMA["properties"])


def timestamp(value):
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def parse_time(value):
    result = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if result.tzinfo is None:
        raise ValueError("timestamp requires a timezone")
    return result.astimezone(timezone.utc)


def encode(event):
    return json.dumps(event, sort_keys=True, separators=(",", ":"), allow_nan=False).encode("utf-8")


def unique_object(pairs):
    result = dict(pairs)
    if len(pairs) != len(result):
        raise ValueError("duplicate JSON key")
    return result


def invalid_constant(value):
    raise ValueError(f"invalid JSON constant {value}")


def decode(payload):
    try:
        event = json.loads(bytes(payload).decode("utf-8"), object_pairs_hook=unique_object,
                           parse_constant=invalid_constant)
    except (ValueError, TypeError, RecursionError):
        return None, "MALFORMED_JSON"
    if not isinstance(event, dict):
        return None, "INVALID_SCHEMA"
    if type(event.get("schema_version")) is int and event["schema_version"] != 1:
        return None, "UNSUPPORTED_VERSION"
    if (type(event.get("schema_version")) is not int or type(event.get("amount_minor")) is not int
            or not VALIDATOR.is_valid(event)):
        return None, "INVALID_SCHEMA"
    try:
        parse_time(event["event_ts"])
    except ValueError:
        return None, "INVALID_TIMESTAMP"
    return event, None
