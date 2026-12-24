"""Deterministic, random-access transaction lifecycles."""

import random
from dataclasses import dataclass
from datetime import datetime, timedelta
from uuid import NAMESPACE_URL, uuid5

from txintel.contract import encode, timestamp


@dataclass(frozen=True)
class Record:
    key: bytes
    value: bytes | None


def transaction(seed, index, start, scenario="normal", clock_rate=5):
    rng = random.Random(f"{seed}/{index}")
    tx_id = uuid5(NAMESPACE_URL, f"txintel/{seed}/{index}")
    instant = start + timedelta(milliseconds=index * 1000 // clock_rate)
    merchant = rng.choices(range(1, 9), weights=[35, 20, 12, 10, 8, 6, 5, 4])[0]
    currency = rng.choices(["USD", "EUR", "GBP"], weights=[70, 20, 10])[0]
    amount = min(250000, max(199, int(rng.lognormvariate(8.1, 0.9))))
    failed = rng.random() < (0.28 if scenario == "peak" and merchant == 1 else 0.08)
    review = rng.random() < 0.14
    refunded = not failed and rng.random() < 0.09

    def event(kind, delay, status=None):
        return {
            "event_id": str(uuid5(tx_id, kind)), "transaction_id": str(tx_id),
            "customer_id": f"customer-{rng_customer}", "merchant_id": f"merchant-{merchant:02}",
            "event_type": kind, "event_ts": timestamp(instant + timedelta(milliseconds=delay)),
            "currency": currency, "amount_minor": amount, "schema_version": 1, "status": status,
        }

    rng_customer = rng.randrange(1, 2501)
    authorization = event("AUTHORIZED", 0)
    outcome = event("PAYMENT_FAILED" if failed else "PAYMENT_SUCCEEDED", rng.randint(500, 3500))
    events = [authorization]
    if review:
        events.append(event("STATUS_CHANGED", 300, "PENDING_REVIEW"))
    events.append(outcome)
    if refunded:
        events.append(event("REFUNDED", rng.randint(4000, 30000)))

    key = str(tx_id).encode()
    if scenario != "exceptional":
        return [Record(key, encode(item)) for item in events]
    if index % 7 == 0:
        events.reverse()
    records = [Record(key, encode(item)) for item in events]
    if index % 5 == 0:
        records.append(Record(key, encode(outcome)))
    if index % 11 == 0:
        records.append(Record(key, b'{"broken":'))
    if index % 13 == 0:
        records.append(Record(key, encode({**outcome, "schema_version": 2})))
    if index % 17 == 0:
        old = event("AUTHORIZED", -900_000)
        old["event_id"] = str(uuid5(tx_id, "delayed"))
        records.insert(0, Record(key, encode(old)))
    return records


def records(seed: int, count: int, start: datetime, scenario="normal", clock_rate=5):
    for index in range(count):
        yield from transaction(seed, index, start, scenario, clock_rate)
