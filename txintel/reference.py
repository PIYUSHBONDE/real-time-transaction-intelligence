"""Independent integer-arithmetic oracle for incremental Gold results."""

from collections import defaultdict
from datetime import datetime, timezone


def utc(value):
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace("Z", "+00:00"))
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def gold_reference(events, window_seconds=60):
    result = defaultdict(lambda: [0, 0, 0, 0, 0])
    for event in events:
        kind = event["event_type"]
        if kind not in {"PAYMENT_SUCCEEDED", "PAYMENT_FAILED", "REFUNDED"}:
            continue
        epoch = int(utc(event["event_ts"]).timestamp())
        bucket = epoch - epoch % window_seconds
        row = result[(bucket, event["merchant_id"], event["currency"])]
        if kind == "PAYMENT_SUCCEEDED":
            row[0] += 1
            row[3] += event["amount_minor"]
        elif kind == "PAYMENT_FAILED":
            row[1] += 1
        else:
            row[2] += 1
            row[4] += event["amount_minor"]
    return dict(result)


def paying_customers_reference(events, window_seconds=60):
    customers_by_window = defaultdict(set)
    for event in events:
        kind = event["event_type"]
        if kind not in {"PAYMENT_SUCCEEDED", "PAYMENT_FAILED", "REFUNDED"}:
            continue
        epoch = int(utc(event["event_ts"]).timestamp())
        window_start = epoch - epoch % window_seconds
        customers = customers_by_window[(window_start, event["merchant_id"])]
        if kind == "PAYMENT_SUCCEEDED":
            customers.add(event["customer_id"])
    return {group: len(customers) for group, customers in customers_by_window.items()}


def lifecycle_reference(events):
    priority = {"AUTHORIZED": 1, "STATUS_CHANGED": 2, "PAYMENT_FAILED": 3,
                "PAYMENT_SUCCEEDED": 3, "REFUNDED": 4}
    states = {}
    for event in events:
        tx = event["transaction_id"]
        rank = priority[event["event_type"]]
        if tx not in states or rank > states[tx][0]:
            states[tx] = (rank, event["status"] or event["event_type"])
    return {tx: state for tx, (_, state) in states.items()}
