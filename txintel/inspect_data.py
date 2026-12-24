"""Inspect actual Delta tables and compare them with an independent batch oracle."""

import argparse
import json
import math
import os
from collections import Counter
from pathlib import Path

from deltalake import DeltaTable
from deltalake.exceptions import TableNotFoundError

from txintel.reference import gold_reference, paying_customers_reference, utc


ROOT = Path(os.getenv("DATA_ROOT", "/data"))
FIXTURE = Path(__file__).resolve().parents[1] / "fixtures/reference.json"
MEASURES = ("successes", "failures", "refunds", "gross_minor", "refund_minor")


def load(name):
    try:
        table = DeltaTable(str(ROOT / name))
        return table.version(), table.to_pyarrow_dataset().to_table(use_threads=False).to_pylist()
    except TableNotFoundError:
        return -1, []


def quantile(values, percentile):
    return round(sorted(values)[math.ceil(len(values) * percentile) - 1], 3) if values else None


def inspect(run_id=None, steps=(), window_seconds=60):
    bronze_version, bronze = load("bronze")
    silver_version, silver = load("silver")
    gold_version, gold = load("gold_windows")
    quality_version, quality = load("gold_quality")
    customer_version, customers = load("gold_paying_customers")
    rows_by_id = {item["source_id"]: item for item in silver}
    accepted = [item for item in silver if item["disposition"] == "ACCEPTED"]
    reported = {(row["disposition"], row["reason"]): row["count"] for row in quality}
    expected_quality = Counter((item["disposition"], item["reason"] or "OK") for item in silver)
    expected_gold = gold_reference(accepted, window_seconds)
    actual_gold = {(int(utc(item["window_start"]).timestamp()), item["merchant_id"], item["currency"]):
                   [int(item[field]) for field in MEASURES] for item in gold}
    actual_customer_counts = {
        (int(utc(row["window_start"]).timestamp()), row["merchant_id"]): row["paying_customers"]
        for row in customers
    }
    expected_customer_counts = paying_customers_reference(accepted, window_seconds)
    rates_match = True
    for row in gold:
        success, failure, refund = (row[name] for name in MEASURES[:3])
        total = success + failure
        expected_rates = (success / total if total else None, failure / total if total else None,
                          refund / success if success else None)
        expected_anomaly = ("ELEVATED_FAILURE_RATE" if total >= 10 and failure / total >= 0.2 else
                            "ELEVATED_REFUND_ACTIVITY" if refund >= 3 and (success == 0 or refund / success >= 0.25) else None)
        observed_rates = tuple(row[name] for name in ("success_rate", "failure_rate", "refund_rate"))
        rates_match &= (observed_rates == expected_rates and row["transaction_count"] == total
                        and row["net_minor"] == row["gross_minor"] - row["refund_minor"]
                        and row["anomaly"] == expected_anomaly)

    fixture_data = json.loads(FIXTURE.read_text())
    observed_fixtures = {}
    fixture_errors = []
    for item in bronze:
        if not (item["run_id"] or "").startswith("fixture-"):
            continue
        row = rows_by_id.get(item["source_id"])
        if row:
            headers = dict((header["key"], header["value"]) for header in item["headers"])
            case = headers["case_id"].decode()
            observed_fixtures[case] = (row["reason"] or row["disposition"], item)
    for step in steps:
        for row in fixture_data[step]:
            if row["case"] not in observed_fixtures:
                fixture_errors.append(f"missing {row['case']}")
                continue
            actual, item = observed_fixtures[row["case"]]
            expected_payload = row["raw"].encode() if "raw" in row else json.dumps(
                row["payload"], sort_keys=True, separators=(",", ":")).encode()
            if actual != row["expected"] or item["raw_payload"] != expected_payload or item["raw_key"] != row["key"].encode():
                fixture_errors.append(f"{row['case']}: expected {row['expected']}, found {actual}")

    selected = [item for item in silver if run_id is None or item["run_id"] == run_id]
    latency = [(utc(row["processed_at"]).timestamp() - row["published_ms"] / 1000)
               for row in selected if row["published_ms"] is not None]
    fixture_lifecycle = [item for item in accepted if item["transaction_id"] == "00000000-0000-0000-0000-000000000001"]
    current_status = max(fixture_lifecycle, key=lambda row: (row["status_rank"], row["event_ts"]))["event_status"] if fixture_lifecycle else None
    return {
        "versions": {"bronze": bronze_version, "silver": silver_version, "gold_windows": gold_version,
                     "gold_quality": quality_version, "gold_paying_customers": customer_version},
        "bronze_rows": len(bronze), "silver_rows": len(silver), "gold_rows": len(gold),
        "unique_bronze_positions": len({item["source_id"] for item in bronze}) == len(bronze),
        "unique_silver_positions": len(rows_by_id) == len(silver),
        "unique_accepted_event_ids": len({item["event_id"] for item in accepted}) == len(accepted),
        "unique_accepted_slots": len({(item["transaction_id"], item["business_slot"]) for item in accepted}) == len(accepted),
        "gold_matches_batch": actual_gold == expected_gold and len(actual_gold) == len(gold) and rates_match,
        "quality_matches_silver": reported == expected_quality and len(reported) == len(quality),
        "paying_customers_match_batch": (customer_version >= 0 and len(actual_customer_counts) == len(customers)
                                         and actual_customer_counts == expected_customer_counts),
        "paying_customers_by_window": [
            {"window_start": utc(row["window_start"]).isoformat(), "merchant_id": row["merchant_id"],
             "paying_customers": row["paying_customers"]}
            for row in sorted(customers, key=lambda row: (row["window_start"], row["merchant_id"]))
        ],
        "published_to_silver_seconds": {"p50": quantile(latency, .50), "p95": quantile(latency, .95),
                                        "max": round(max(latency), 3) if latency else None},
        "fixture_errors": fixture_errors,
        "fixture_observed": {case: reason for case, (reason, _) in observed_fixtures.items()},
        "lifecycle_fixture_a": current_status,
        "selected_rows": len(selected), "selected_accepted_events": sorted(item["event_id"] for item in selected
                                                                             if item["disposition"] == "ACCEPTED"),
        "selected_dispositions": dict(Counter(item["disposition"] for item in selected)),
        "totals_by_currency": {currency: dict(zip(MEASURES, (sum(int(row[field]) for row in gold if row["currency"] == currency)
                                                            for field in MEASURES)))
                               for currency in sorted({item["currency"] for item in gold})},
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run-id")
    parser.add_argument("--steps", nargs="*", default=[])
    parser.add_argument("--window-seconds", type=int, default=60)
    print(json.dumps(inspect(**vars(parser.parse_args())), sort_keys=True))


if __name__ == "__main__":
    main()
