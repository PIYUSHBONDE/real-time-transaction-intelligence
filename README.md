# Real-Time Transaction Intelligence

A local payment analytics platform built with Apache Kafka, PySpark Structured Streaming, and Delta Lake. It publishes deterministic payment lifecycles, keeps raw Kafka records for investigation, and serves event-time merchant metrics through Streamlit.

[![USD payment outcomes rise from 2,564 to 2,859 after a new Kafka publication](docs/evidence/demo-preview.gif)](docs/evidence/demo.webm)

The preview shows the USD dashboard before and after a 916-event publication across three currencies. [Full 48-second recording](docs/evidence/demo.webm) · [Benchmark results](docs/silver-sustained-load.md) · [Run the demo](docs/demo.md)

## Results on a local Docker stack

In a matched 100,025-event workload, replacing an insert-only Silver merge with an atomic append after the source-position check reduced p95 micro-batch time from **16.47 to 12.83 seconds (22%)**. End-to-end throughput measured 786 and 778 events/s, respectively. The test used a single Silver writer, one Kafka broker, and local Spark. Each variant ran once with the same seeds and settings.

The two runs matched on event dispositions and reconciled all Gold metrics against the batch reference. A post-commit Spark restart recovered from its checkpoint, and all 40 replayed records were classified as duplicates. [Raw measurements](docs/evidence/silver-sustained-load.json)

## Run locally

Use Docker Compose v2 with Linux containers. Allow roughly 7 GiB and four CPU threads for Docker, and allow time for the first image build. Python 3.11 on the host is only needed for the verification and benchmark drivers.

```sh
docker compose up -d --build --wait --wait-timeout 300
docker compose ps -a
docker compose exec -T producer python -m txintel.producer publish --run-id demo-01 --seed 42 --start 2025-01-01T00:00:00Z --count 1200 --clock-rate 500 --scenario peak
```

The command uses historical event time so inspecting the same run is reproducible. To publish live, set `--start` to the current UTC timestamp, set `--clock-rate` to match the simulated transaction pace, and choose a bounded `--rate` in events per second. Use a new run ID and seed for a distinct workload. Reuse the original run ID, seed, start time, scenario, and count when resuming. Start later than the existing admission frontier for a fresh forward-moving scenario.

- [Business dashboard](http://127.0.0.1:8501) refreshes Gold every five seconds.
- [Pipeline dashboard](http://127.0.0.1:3000/d/txintel-pipeline) shows throughput, offsets, latency, state, and data quality.
- `docker compose logs -f spark producer` shows correlated publish and micro-batch progress.
- `docker compose down` stops the stack and retains its named volumes.

## Verify correctness and recoverability

```sh
docker compose exec -T producer python -m pytest -q
docker compose down
python ops/validate.py --project txintel-validation --output review-evidence/validation.json
python ops/benchmark.py --project txintel-validation --validation review-evidence/validation.json --output review-evidence/benchmark.json
```

Use an empty project for validation. The driver deliberately stops the selected project’s broker and Spark driver. It records unit results, raw source counts, the independent Gold comparison, and observed recovery times. Run the benchmark after validation or against a new project. Choose distinct run IDs and a later event-time start when repeating against retained volumes. `DASHBOARD_PORT` and `GRAFANA_PORT` can be set for a parallel project.

| Stage | Responsibility |
| --- | --- |
| Kafka | Three transaction partitions keyed by transaction ID. Each publish transaction commits its records and next deterministic simulator cursor together. |
| Bronze | Immutable Kafka bytes, headers, broker timestamp, ingestion time, and source position. |
| Silver | Versioned validation, quarantine, event-time admission, permanent event and business-key deduplication, and lifecycle precedence. |
| Gold | Stateful 60-second payment metrics, exact distinct paying customers by merchant, anomalies, and quality totals. |

See the [architecture](docs/architecture.md), [contract and metric definitions](docs/data-model.md), [design decisions](docs/decisions.md), and [operations guide](docs/operations.md). See the [measured benchmark](docs/benchmark-results.md), [failure recovery results](docs/recovery-results.md), and [clean deployment check](docs/evidence/d-drive-smoke.json).

See the [matched sustained-load comparison](docs/silver-sustained-load.md) for the current pipeline’s Silver optimization and replay evidence.

## Dashboards

### Merchant performance and distinct paying customers

![Merchant performance, anomaly alerts, and distinct paying customers for a selected UTC window](docs/evidence/paying-customers-dashboard.png)

[Payment activity](docs/evidence/business-dashboard.png) · [Data quality and rejected records](docs/evidence/data-quality.png)

### Pipeline monitoring

![Grafana dashboard showing query health, throughput, Kafka lag, Spark batch duration, and data quality](docs/evidence/pipeline-dashboard.png)
