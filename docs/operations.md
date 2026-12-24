# Local operations

## Configuration

| Setting | Default | Meaning |
| --- | --- | --- |
| `TRANSACTIONS_TOPIC` | `transactions.v1` | Active Kafka input topic. |
| `PROGRESS_TOPIC` | `publication-progress.v1` | Compacted publication cursors. |
| `KAFKA_PARTITIONS` | `3` | Partition count on initial creation. Keep it fixed for a topic and key mapping. |
| `SPARK_MASTER` | `local[4]` | Local Spark execution slots. |
| `SPARK_DRIVER_MEMORY` | `2g` | JVM driver heap. |
| `SHUFFLE_PARTITIONS` | `4` | Stateful Gold shuffle and Spark joins. |
| `TRIGGER_SECONDS` | `3` | Processing-time micro-batch cadence. |
| `MAX_OFFSETS_PER_TRIGGER` | `20000` | Kafka offset budget per Bronze micro-batch. Control markers can occupy offsets. |
| `LATENESS_SECONDS` | `120` | Silver admission cutoff and Gold watermark delay. |
| `WINDOW_SECONDS` | `60` | Gold UTC event-time window width. |
| `DASHBOARD_PORT`, `GRAFANA_PORT` | `8501`, `3000` | localhost-only demo ports. |
| `ENABLE_PRODUCER_FAULTS` | `0` | Enable the producer interruption hook for integration drills. |

Change state-defining settings such as the shuffle partitions, lateness, or window width in a fresh project with fresh checkpoints and output volumes. Bring known data over with an explicit replay or migration. Ordinary restarts use existing volumes and the same settings. The paying-customer query initializes its own Delta table and checkpoint on first startup. It backfills from retained Silver in event-time order, then processes new events. Existing queries resume their own checkpoints.

## Inspect and replay

```sh
docker compose exec -T dashboard python -m txintel.inspect_data
docker compose exec -T producer python -m txintel.producer replay --run-id investigation-01
docker compose exec -T producer python -m txintel.producer replay --target transactions.v1 --run-id idempotency-check
```

The default replay copies retained committed records into `transactions.replay.v1`. The command captures bounded source offsets, preserves payload and key bytes, and adds original source coordinates in a header. It commits replay batches, so a manual restart of a partially completed replay can produce new transport positions. Silver keeps business totals stable for previously accepted event IDs. The third command intentionally republishes into the active input, increasing Bronze and quality totals. Kafka retention is seven days, while the live Bronze volume preserves source bytes for older investigation. Keep exact batch ordering when reproducing watermark admission.

## Interpret metrics

Prometheus scrapes the producer and Spark internally. Grafana shows cumulative quality counts and the recent producer retry events. Spark’s offset lag is the latest offset minus the processed source end offset as reported by Structured Streaming. It measures positions, including Kafka control records. Query progress logs include the stable query ID, per-restart run ID, batch ID, source offsets, batch timings, and state-store counters. `published_ms` supports per-record publish-to-Silver timing. The benchmark also measures wall time until the complete workload is visible and reconciled in Gold.

The fault harness tests a producer exit before transaction commit, Spark exit after a Silver commit before checkpoint acknowledgement, Spark SIGKILL followed by restart with pending data, temporary Kafka outage, and bounded replay. Preserve the Kafka and Delta volumes when reproducing checkpoint recovery. Spark is configured to fail if expected Kafka offsets have expired. Restore input from the remaining Bronze or backup data before starting a deliberate rebuild.
