import json
from collections import Counter
from datetime import datetime, timezone
from pathlib import Path

import pytest

from txintel.contract import decode, encode
from txintel.reference import gold_reference, lifecycle_reference, paying_customers_reference
from txintel.simulator import records


START = datetime(2025, 1, 1, tzinfo=timezone.utc)
FIXTURE = Path(__file__).resolve().parents[1] / "fixtures/reference.json"


def test_simulator_is_deterministic_and_respects_key():
    first = list(records(42, 100, START))
    assert first == list(records(42, 100, START))
    assert first != list(records(43, 100, START))
    events = [decode(row.value)[0] for row in first]
    assert all(row.key.decode() == event["transaction_id"] for row, event in zip(first, events))
    assert len({event["event_id"] for event in events}) == len(first)
    assert len({event["transaction_id"] for event in events}) == 100
    assert {event["event_type"] for event in events} == {
        "STATUS_CHANGED", "PAYMENT_FAILED", "PAYMENT_SUCCEEDED", "AUTHORIZED", "REFUNDED",
    }


def test_exceptional_traffic_contains_each_injected_condition():
    cases = [decode(row.value) for row in records(42, 40, START, "exceptional")]
    errors = {error for _, error in cases if error}
    events = [event for event, _ in cases if event]
    counts = Counter(event["event_id"] for event in events)
    assert {"MALFORMED_JSON", "UNSUPPORTED_VERSION"} <= errors
    assert max(counts.values()) > 1
    assert any(event["event_ts"] < "2025-01-01" for event in events)
    assert any(first["event_ts"] > second["event_ts"] and first["transaction_id"] == second["transaction_id"]
               for first, second in zip(events, events[1:]))


@pytest.mark.parametrize(("change", "expected"), [
    ({"amount_minor": 1.0}, "INVALID_SCHEMA"),
    ({"amount_minor": "1100"}, "INVALID_SCHEMA"),
    ({"amount_minor": True}, "INVALID_SCHEMA"),
    ({"amount_minor": 0}, "INVALID_SCHEMA"),
    ({"schema_version": 3}, "UNSUPPORTED_VERSION"),
    ({"schema_version": True}, "INVALID_SCHEMA"),
    ({"event_ts": "2025-02-29T00:00:00.000Z"}, "INVALID_TIMESTAMP"),
    ({"event_ts": "2025-01-01T00:00:00.000"}, "INVALID_SCHEMA"),
    ({"currency": "XYZ"}, "INVALID_SCHEMA"),
    ({"status": "PENDING_REVIEW"}, "INVALID_SCHEMA"),
    ({"unexpected": 1}, "INVALID_SCHEMA"),
])
def test_contract_validation(change, expected):
    record = next(records(42, 1, START))
    event, error = decode(record.value)
    assert error is None
    assert decode(encode({**event, **change})) == (None, expected)


@pytest.mark.parametrize("data", [b"{", b"\xff", b'{"x":1,"x":2}', b'{"x":NaN}', None])
def test_preserve_and_classify_malformed_input(data):
    assert decode(data) == (None, "MALFORMED_JSON")


def test_fixture_oracle_has_hand_counted_money_and_order_independent_lifecycle():
    stages = json.loads(FIXTURE.read_text())
    events = [item["payload"] for stage in stages.values() for item in stage if item["expected"] == "ACCEPTED"]
    metric_rows = gold_reference(reversed(events))
    start = int(START.timestamp())
    assert metric_rows[(start, "merchant-fixture", "USD")] == [2, 1, 1, 3600, 1000]
    assert metric_rows[(start + 120, "merchant-fixture", "USD")] == [2, 0, 0, 10500, 0]
    assert lifecycle_reference(reversed(events))[events[0]["transaction_id"]] == "REFUNDED"


def test_paying_customers_count_captures_once_per_merchant_and_window():
    stages = json.loads(FIXTURE.read_text())
    cases = stages["customers_seed"] + stages["customers"]
    events = [row["payload"] for row in cases if row["expected"] == "ACCEPTED"]
    window = int(START.timestamp()) + 9 * 60
    assert paying_customers_reference(reversed(events)) == {
        (window, "merchant-customer-a"): 2,
        (window, "merchant-customer-b"): 1,
        (window, "merchant-customer-c"): 0,
        (window + 60, "merchant-customer-a"): 1,
    }
