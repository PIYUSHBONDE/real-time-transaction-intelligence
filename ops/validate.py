"""Run real Kafka/Spark/Delta correctness and failure drills on an empty Compose project."""

import argparse
import json
import re
import time
from datetime import datetime, timezone
from pathlib import Path

from compose_run import Stack, consistent, last_json, metric, wait_for


def validate(stack, evidence, persist):
    def record(name, **result):
        evidence["checks"].append({"name": name, **result})
        persist()
        print(json.dumps(evidence["checks"][-1], sort_keys=True), flush=True)

    stack.env["ENABLE_PRODUCER_FAULTS"] = "1"
    stack.start()
    assert stack.inspect()["bronze_rows"] == 0, "use an empty Compose project"
    unit = stack.exec("producer", "python", "-m", "pytest", "-q")
    evidence["unit_test_output"] = unit.stdout.strip()
    record("unit tests", output=unit.stdout.strip())

    steps = []
    count = 0
    for step in ("initial", "advance"):
        count += last_json(stack.exec("producer", "python", "-m", "txintel.fixture", step).stdout)["events_committed"]
        steps.append(step)
        snapshot = stack.wait_data(lambda data: consistent(data) and data["bronze_rows"] == count,
                                   label=step, steps=steps)
        record(f"reference {step}", snapshot=snapshot)
    assert snapshot["totals_by_currency"] == {"USD": {"successes": 3, "failures": 1, "refunds": 1,
                                                       "gross_minor": 6900, "refund_minor": 1000}}

    before_start = metric(stack.metrics("spark", 9101), "txintel_spark_started_timestamp_seconds")
    code = "from pathlib import Path; p=Path('/data/control'); p.mkdir(exist_ok=True); (p/'silver.once').touch()"
    stack.exec("spark", "python", "-c", code)
    recovery_started = time.monotonic()
    count += last_json(stack.exec("producer", "python", "-m", "txintel.fixture", "fault").stdout)["events_committed"]
    steps.append("fault")
    wait_for(lambda: metric(stack.metrics("spark", 9101), "txintel_spark_started_timestamp_seconds"),
             lambda stamp: stamp is not None and stamp > before_start, "Spark driver restart", timeout=240)
    snapshot = stack.wait_data(lambda data: consistent(data) and data["bronze_rows"] == count,
                               label="post-commit Silver restart", steps=steps, timeout=240)
    assert snapshot["lifecycle_fixture_a"] == "REFUNDED"
    assert snapshot["totals_by_currency"] == {"USD": {"successes": 4, "failures": 1, "refunds": 1,
                                                       "gross_minor": 14100, "refund_minor": 1000}}
    fault_log = next(line for line in stack.logs("spark").splitlines() if '"event": "injected_spark_exit_after_commit"' in line)
    record("Spark exit after Silver commit and checkpoint restart", seconds=round(time.monotonic() - recovery_started, 2),
           fault=last_json(fault_log), snapshot=snapshot, duplicate_silver_positions=0)

    # Kill Spark outside a writer callback, then publish while the consumer is down.
    stack.run("kill", "-s", "SIGKILL", "spark")
    recovery_started = time.monotonic()
    late_args = ["--run-id", "producer-recovery", "--start", "2025-01-01T00:05:00Z",
                 "--count", "80", "--seed", "617", "--batch-size", "20"]
    interrupted = stack.exec("producer", "python", "-m", "txintel.producer", "publish", *late_args,
                             "--crash-at", "20", check=False)
    assert interrupted.returncode != 0
    wait_for(lambda: stack.metrics("producer", 9100), bool, "producer server restart")
    recovered = last_json(stack.exec("producer", "python", "-m", "txintel.producer", "publish", *late_args).stdout)
    assert recovered["resume_at"] == 20
    producer_seconds = round(time.monotonic() - recovery_started, 2)
    inspection = """from txintel.simulator import records
from txintel.contract import parse_time, decode
import json
events = [decode(row.value)[0]['event_id'] for row in records(617, 80, parse_time('2025-01-01T00:05:00Z'))]
print(json.dumps({'event_ids': sorted(events)}))"""
    expected = last_json(stack.exec("producer", "python", "-c", inspection).stdout)["event_ids"]
    count += len(expected)
    stack.run("up", "-d", "--no-deps", "spark")
    snapshot = stack.wait_data(lambda data: consistent(data) and data["bronze_rows"] == count,
                               label="catchup after SIGKILL", run_id="producer-recovery", steps=steps, timeout=240)
    assert snapshot["selected_accepted_events"] == expected
    assert snapshot["selected_dispositions"] == {"ACCEPTED": len(expected)}
    record("producer interruption and broker cursor resume while Spark was down", producer_seconds=producer_seconds,
           spark_and_producer_seconds=round(time.monotonic() - recovery_started, 2), resume_at=recovered["resume_at"],
           expected_events=len(expected), actual_events=snapshot["selected_rows"], lost=0, duplicate_from_abort=0)

    outage_started = time.monotonic()
    stack.run("stop", "-t", "5", "kafka")
    pending = stack.background("producer", "python", "-m", "txintel.producer", "publish",
                               "--run-id", "broker-outage", "--start", "2025-01-01T00:07:00Z", "--count", "28",
                               "--seed", "618", "--batch-size", "14")
    try:
        time.sleep(9)
    finally:
        stack.run("start", "kafka")
    stdout, stderr = pending.communicate(timeout=160)
    if pending.returncode:
        raise RuntimeError(f"outage publication did not recover\n{stdout}\n{stderr}")
    after_outage = last_json(stdout)
    retries = metric(stack.metrics("producer", 9100), "txintel_producer_retries_total", '{operation="init"}')
    assert retries and retries > 0
    count += after_outage["events_committed"]
    snapshot = stack.wait_data(lambda data: consistent(data) and data["bronze_rows"] == count,
                               label="Kafka outage catchup", run_id="broker-outage", steps=steps, timeout=240)
    assert snapshot["selected_dispositions"] == {"ACCEPTED": after_outage["events_committed"]}
    record("temporary Kafka unavailability", seconds=round(time.monotonic() - outage_started, 2),
           observed_init_retries=retries, committed=after_outage["events_committed"], actual=snapshot["selected_rows"])

    count += last_json(stack.exec("producer", "python", "-m", "txintel.fixture", "customers_seed").stdout)["events_committed"]
    steps.append("customers_seed")
    initial_customers = stack.wait_data(lambda data: consistent(data) and data["bronze_rows"] == count,
                                        label="first customer micro-batch", steps=steps)
    assert {"window_start": "2025-01-01T00:09:00+00:00", "merchant_id": "merchant-customer-a",
            "paying_customers": 1} in initial_customers["paying_customers_by_window"]
    count += last_json(stack.exec("producer", "python", "-m", "txintel.fixture", "customers").stdout)["events_committed"]
    steps.append("customers")
    snapshot = stack.wait_data(lambda data: consistent(data) and data["bronze_rows"] == count,
                               label="distinct paying customers", steps=steps)
    customer_counts = {
        (row["window_start"], row["merchant_id"]): row["paying_customers"]
        for row in snapshot["paying_customers_by_window"] if row["merchant_id"].startswith("merchant-customer-")
    }
    assert customer_counts == {
        ("2025-01-01T00:09:00+00:00", "merchant-customer-a"): 2,
        ("2025-01-01T00:09:00+00:00", "merchant-customer-b"): 1,
        ("2025-01-01T00:09:00+00:00", "merchant-customer-c"): 0,
        ("2025-01-01T00:10:00+00:00", "merchant-customer-a"): 1,
    }
    record("distinct customers across currencies and event-time windows", snapshot=snapshot)

    totals = snapshot["totals_by_currency"]
    replay_started = time.monotonic()
    replay = last_json(stack.exec("producer", "python", "-m", "txintel.producer", "replay", "--target",
                                  "transactions.v1", "--run-id", "validated-replay").stdout)
    assert replay["records"] == count
    final = stack.wait_data(lambda data: consistent(data) and data["bronze_rows"] == count * 2,
                            label="replayed Kafka offsets", run_id="validated-replay", steps=steps, timeout=240)
    assert final["totals_by_currency"] == totals
    assert final["paying_customers_by_window"] == snapshot["paying_customers_by_window"]
    assert not final["selected_accepted_events"]
    assert final["selected_dispositions"].get("DUPLICATE", 0) > 0
    assert metric(stack.metrics("spark", 9101), "txintel_gold_watermark_drops_total") == 0
    final["selected_accepted_events"] = len(final["selected_accepted_events"])
    record("read-committed Kafka replay and durable deduplication", seconds=round(time.monotonic() - replay_started, 2),
           offsets=replay["offset_bounds"], raw_records_replayed=replay["records"], gold_unchanged=True, snapshot=final)
    for query in ("bronze", "silver", "gold_windows", "gold_quality", "gold_paying_customers"):
        assert metric(stack.metrics("spark", 9101), "txintel_query_running", '{query="' + query + '"}') == 1
    health = stack.exec("dashboard", "python", "-m", "txintel.health", "8501", "/_stcore/health")
    assert health.returncode == 0
    record("dashboard and five live streaming queries", dashboard_health=200, queries=5, gold_watermark_drops=0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default="txintel-validation")
    parser.add_argument("--output", type=Path, default=Path("docs/evidence/validation.json"))
    arguments = parser.parse_args()
    stack = Stack(arguments.project)
    evidence = {"started_utc": datetime.now(timezone.utc).isoformat(), "project": arguments.project,
                "status": "running", "checks": []}
    arguments.output.parent.mkdir(parents=True, exist_ok=True)

    def persist():
        temporary = arguments.output.with_suffix(".tmp")
        temporary.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")
        temporary.replace(arguments.output)

    try:
        persist()
        validate(stack, evidence, persist)
        evidence["status"] = "passed"
    except Exception as exc:
        evidence.update(status="failed", error=str(exc))
        raise
    finally:
        evidence["finished_utc"] = datetime.now(timezone.utc).isoformat()
        persist()
        for service in ("spark", "producer"):
            lines = stack.logs(service).splitlines()
            diagnostic = [re.sub(r'\s+$', '', line) for line in lines if line.startswith("{")]
            arguments.output.with_name(f"{service}-validation.jsonl").write_text("\n".join(diagnostic) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
