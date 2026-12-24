# Local benchmark results

All four workloads reconciled with the independent batch calculation. The measured peak-traffic producer rate increased from **941 to 4,010 events per second** when the Kafka commit batch increased from 10 to 250 transactions. Complete pipeline throughput increased from **135 to 182 events per second**. These two runs used different deterministic seeds and the same 1,600-transaction workload size and Spark settings.

These measurements predate the distinct-paying-customer query. A fresh benchmark includes its stateful workload.

## Workloads and latency

| Scenario | Transactions | Kafka events | Transactions per commit | Producer events/s | Pipeline events/s | Start to Gold confirmation | Publish to Silver p95 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Small normal | 250 | 556 | 250 | 459 | 21.9 | 25.407 s | 11.598 s |
| Peak baseline | 1,600 | 3,548 | 10 | 941 | 134.6 | 26.359 s | 13.088 s |
| Peak batched | 1,600 | 3,552 | 250 | 4,010 | 181.6 | 19.563 s | 6.302 s |
| Exceptional | 250 | 649 | 250 | 1,020 | 31.3 | 20.735 s | 6.129 s |

Producer throughput uses the server's publication operation time, including broker fencing and cursor lookup. Pipeline throughput divides Kafka events by elapsed wall time until Bronze, Silver, quality totals, and Gold agreed with the reference. This includes orchestration and verification polling. Publish-to-Silver measures the event's producer publication header to its Silver processing timestamp. Gold confirmation measures the complete workload.

The exceptional workload produced **541 accepted, 50 duplicate, 15 late, and 43 quarantined** records. The three clean workloads accepted all input records. The observed Bronze source-offset lag gauge was zero in each sampled workload. These bursts stayed within the offset budget and the gauge samples do not establish a bound on backlog between samples.

## Spark batches and resources

| Scenario | Bronze max batch | Silver max batch | Gold windows max batch | Spark peak CPU | Spark peak memory |
| --- | ---: | ---: | ---: | ---: | ---: |
| Small normal | 3.601 s | 8.787 s | 4.467 s | 515% | 1,873 MiB |
| Peak baseline | 4.118 s | 9.072 s | 4.722 s | 626% | 1,930 MiB |
| Peak batched | 2.298 s | 10.103 s | 3.931 s | 605% | 2,076 MiB |
| Exceptional | 2.569 s | 6.480 s | 6.781 s | 434% | 2,080 MiB |

Silver took the longest nonempty micro-batch in both peak runs. The batched run fit in one Silver micro-batch per workload, while the baseline spread across two. Batching improved Kafka publication more than pipeline completion, with Silver validation and merge work accounting for part of the remaining time. Spark's 3-second trigger elapsed before the longest batches completed.

The host used an AMD Ryzen 7 5800H with Docker Engine 29.4.0, 16 VM logical CPUs, and 6.70 GiB VM memory. Kafka 3.9.2 used three partitions and replication factor one. Spark 3.5.7 and Delta 3.3.2 ran with `local[4]`, a 2 GiB driver heap, four shuffle partitions, a 20,000-offset trigger budget, 60-second windows, and 120 seconds of allowed lateness. Python was 3.11.15. CPU is percent of one core. The resource sampler read Linux cgroup v2 CPU time and memory, including cache. Kafka peaked at 538 MiB and the producer at 56 MiB across the four workloads.

## Reproduce

Run `python ops/benchmark.py --project txintel-benchmark` with a current Docker Compose CLI and local images from `docker compose build`. The harness uses a fresh event-time range and stores Spark progress, resource samples, and correctness checks in [benchmark.json](evidence/benchmark.json). This run used the same harness with a local container runtime adapter for exec and cgroup sampling after Docker Desktop's Windows control interface stalled. The benchmark used one measured run per scenario on a laptop. A result characterizes these local workloads and settings.

See [recovery results](recovery-results.md) for interruption times and final correctness.
