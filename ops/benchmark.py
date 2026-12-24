"""Measure completed workloads and retain raw Docker and streaming observations."""

import argparse
import json
import math
import platform
import statistics
import subprocess
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import Event, Thread

from compose_run import Stack, consistent, last_json, metric, wait_for


def system_info():
    fields = '{{json .}}'
    result = subprocess.run(["docker", "info", "--format", fields], capture_output=True, text=True, check=True)
    info = json.loads(result.stdout)
    cpu_model = platform.processor()
    if platform.system() == "Windows":
        command = ["powershell", "-NoProfile", "-Command", "(Get-CimInstance Win32_Processor).Name"]
        cpu_model = subprocess.run(command, text=True, capture_output=True).stdout.strip() or cpu_model
    return {"platform": platform.platform(), "processor": cpu_model, "engine": info["ServerVersion"],
            "docker_cpus": info["NCPU"], "docker_memory_bytes": info["MemTotal"]}


def sample(stack, stop, samples):
    while not stop.is_set():
        started = time.time()
        try:
            stats = stack.run("stats", "--no-stream", "--format", "json", timeout=20)
            measurements = []
            containers = {f"{stack.project}-{service}-1" for service in ("kafka", "spark", "producer")}
            for line in stats.stdout.splitlines():
                if line.startswith("{"):
                    values = json.loads(line)
                    if values.get("Name") in containers:
                        measurements.append({key: values[key] for key in ("Name", "CPUPerc", "MemUsage", "MemPerc")})
            gauges = stack.metrics("spark", 9101)
            samples.append({"epoch": started, "containers": measurements,
                            "kafka_offset_lag": metric(gauges, "txintel_kafka_offset_lag")})
        except (RuntimeError, subprocess.TimeoutExpired, KeyError, ValueError) as exc:
            samples.append({"epoch": started, "sampling_error": str(exc)})
        stop.wait(1)


def collect_progress(stack, since):
    output = []
    for line in stack.logs("spark", since).splitlines():
        if '"event": "spark_progress"' in line and line.startswith("{"):
            output.append(json.loads(line))
    return output


def benchmark(stack, name, count, batch_size, seed, instant, scenario, rate=0, clock_rate=500):
    run_id = f"bench-{name}-{seed}"
    before = stack.inspect(run_id)
    if before["selected_rows"]:
        raise ValueError(f"run {run_id} is already present, use a fresh project or seed range")
    if not consistent(before):
        raise ValueError("wait for existing traffic to settle before benchmarking")
    silver_input_before = metric(stack.metrics("spark", 9101), "txintel_query_input_rows_total", '{query="silver"}') or 0
    start_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    stop = Event()
    samples = []
    worker = Thread(target=sample, args=(stack, stop, samples), daemon=True)
    worker.start()
    started = time.monotonic()
    try:
        publish = last_json(stack.exec("producer", "python", "-m", "txintel.producer", "publish",
                                       "--run-id", run_id, "--count", str(count), "--seed", str(seed),
                                       "--start", instant.isoformat(), "--batch-size", str(batch_size),
                                       "--scenario", scenario, "--clock-rate", str(clock_rate),
                                       "--rate", str(rate)).stdout)
        producer_finished = time.monotonic()
        committed = publish["events_committed"]
        assert committed > 0
        wait_for(lambda: metric(stack.metrics("spark", 9101), "txintel_query_input_rows_total", '{query="silver"}'),
                 lambda rows: rows is not None and rows >= silver_input_before + committed,
                 label=f"Silver consumed {run_id}", timeout=300)
        final = stack.wait_data(lambda result: result["selected_rows"] == committed and consistent(result)
                                and result["bronze_rows"] == before["bronze_rows"] + committed,
                                label=f"Gold reconciled for {run_id}", run_id=run_id, timeout=240)
        finished = time.monotonic()
    finally:
        stop.set()
        worker.join(timeout=26)
    progress = collect_progress(stack, start_utc)
    timings = {}
    for query in ("bronze", "silver", "gold_windows", "gold_quality", "gold_paying_customers"):
        batches = [row for row in progress if row["name"] == query and row["numInputRows"] > 0]
        durations = [row["durationMs"].get("triggerExecution", 0) / 1000 for row in batches]
        if batches:
            timings[query] = {"batches": len(batches), "median_batch_seconds": statistics.median(durations),
                              "max_batch_seconds": max(durations), "p95_batch_seconds": sorted(durations)[math.ceil(.95 * len(durations)) - 1],
                              "source_rows": sum(r["numInputRows"] for r in batches),
                              "max_reported_rows_per_second": max(r["processedRowsPerSecond"] for r in batches)}
    offsets = [row["kafka_offset_lag"] for row in samples if row.get("kafka_offset_lag") is not None]
    duration = finished - started
    history_rows = before["silver_rows"]
    silver_phases = []
    for line in stack.logs("spark", start_utc).splitlines():
        if line.startswith("{") and '"event": "silver_commit"' in line:
            phase = json.loads(line)
            silver_phases.append({**phase, "ledger_rows_before": history_rows})
            history_rows += phase["rows"]
    return {"name": name, "run_id": run_id, "scenario": scenario, "seed": seed, "transactions": count,
            "batch_transactions": batch_size, "event_start": instant.isoformat(), "producer": publish,
            "offered_events_per_second": rate, "simulated_transactions_per_second": clock_rate,
            "ledger_rows_before": before["silver_rows"], "silver_phases": silver_phases,
            "publish_start_to_gold_visible_seconds": round(duration, 3),
            "publish_return_to_gold_visible_seconds": round(finished - producer_finished, 3),
            "pipeline_events_per_second": round(committed / duration, 3),
            "published_to_silver_seconds": final["published_to_silver_seconds"], "dispositions": final["selected_dispositions"],
            "max_sampled_offset_lag": max(offsets) if offsets else None, "query_timings": timings,
            "resource_samples": samples, "spark_progress": progress, "gold_matches_batch": final["gold_matches_batch"],
            "paying_customers_match_batch": final["paying_customers_match_batch"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", default="txintel-benchmark")
    parser.add_argument("--profile", choices=("quick", "sustained"), default="quick")
    parser.add_argument("--output", type=Path, default=Path("docs/evidence/benchmark.json"))
    parser.add_argument("--validation", type=Path, default=Path("docs/evidence/validation.json"))
    parser.add_argument("--start")
    parser.add_argument("--seed", type=int)
    parser.add_argument("--small", type=int)
    parser.add_argument("--large", type=int)
    args = parser.parse_args()
    sustained = args.profile == "sustained"
    stack = Stack(args.project)
    if sustained:
        stack.env.setdefault("MAX_OFFSETS_PER_TRIGGER", "7000")
    stack.start()
    if sustained and stack.inspect()["bronze_rows"]:
        raise ValueError("use an empty Compose project for matched sustained measurements")
    config = json.loads(stack.run("config", "--format", "json").stdout)["services"]
    topics = stack.exec("kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:29092", "--describe",
                        "--topic", config["spark"]["environment"]["TRANSACTIONS_TOPIC"]).stdout.splitlines()[0].split("Configs:")[0]
    evidence = {"system": system_info(), "topic": topics.strip(), "software": {name: config[name]["image"] for name in
                ("kafka", "spark", "producer", "dashboard", "prometheus", "grafana")},
                "spark_settings": {key: config["spark"]["environment"][key] for key in ("SPARK_MASTER", "SPARK_DRIVER_MEMORY",
                                  "SHUFFLE_PARTITIONS", "TRIGGER_SECONDS", "MAX_OFFSETS_PER_TRIGGER", "LATENESS_SECONDS",
                                  "WINDOW_SECONDS")}, "spark_version": "3.5.7", "delta_version": "3.3.2", "results": []}
    if args.validation.exists():
        results = json.loads(args.validation.read_text())
        evidence["recovery_drills"] = [{key: value for key, value in item.items() if key == "name" or key.endswith("seconds")}
                                       for item in results["checks"] if any(key.endswith("seconds") for key in item)]
    instant = datetime.fromisoformat(args.start or ("2025-01-03T00:00:00+00:00" if sustained else "2025-01-02T00:00:00+00:00"))
    if instant.tzinfo is None:
        raise ValueError("benchmark start requires a timezone")
    small = args.small if args.small is not None else (4500 if sustained else 250)
    large = args.large if args.large is not None else (45000 if sustained else 1600)
    seed = args.seed if args.seed is not None else (8101 if sustained else 7100)
    rate, clock_rate = (1400, 1200) if sustained else (0, 500)
    workloads = ([("10k", small, 500, "normal"), ("100k", large, 500, "normal")] if sustained else
                 [("small", small, 250, "normal"), ("baseline", large, 10, "peak"),
                  ("batched", large, 250, "peak"), ("exceptional", small, 250, "exceptional")])
    args.output.parent.mkdir(parents=True, exist_ok=True)
    try:
        for index, (name, count, batch_size, scenario) in enumerate(workloads):
            result = benchmark(stack, name, count, batch_size, seed + index,
                               instant + timedelta(minutes=5 * index), scenario, rate, clock_rate)
            evidence["results"].append(result)
            print(json.dumps({key: result[key] for key in ("name", "producer", "pipeline_events_per_second",
                                                           "dispositions", "gold_matches_batch")}), flush=True)
        evidence["status"] = "passed"
    except Exception as exc:
        evidence.update(status="failed", error=str(exc))
        raise
    finally:
        args.output.write_text(json.dumps(evidence, indent=2) + "\n", encoding="utf-8")


if __name__ == "__main__":
    main()
