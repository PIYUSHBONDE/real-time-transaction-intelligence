# Sustained load and Silver optimization

The larger matched workload delivered **100,025 Kafka events** after a **9,997-event** warm tier. Pipeline throughput moved from **786 to 778 events/s** (-0.9%). Silver micro-batch p95 moved from **16.47 s to 12.83 s** (-22.1%). These are single-run comparisons on a local Docker laptop. The figures include the exact distinct-paying-customer query.

| Kafka events | Silver writer | Silver batches | Silver batch p95 | Pipeline events/s | Publication-to-Silver p95 | Spark peak memory | Spark peak CPU |
| ---: | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 9,997 | MERGE baseline | 2 | 13.69 s | 206 | 20.87 s | 2,231 MiB | 840% |
| 9,997 | Checked append | 2 | 13.04 s | 222 | 20.56 s | 2,623 MiB | 941% |
| 100,025 | MERGE baseline | 7 | 16.47 s | 786 | 24.39 s | 3,112 MiB | 909% |
| 100,025 | Checked append | 8 | 12.83 s | 778 | 22.51 s | 3,228 MiB | 956% |

Pipeline throughput measures publication start to independent Gold reconciliation, including snapshot and verification overhead. Publish-to-Silver latency compares the producer timestamp to Silverâ€™s processing timestamp. CPU uses one core as 100%. Linux cgroup v2 measurements include container memory and its file cache. Each tier ran once per writer. With few batches, the nearest-rank p95 can equal the maximum.

## What changed

Silverâ€™s existing left anti-join checks all committed Kafka positions. The baseline performed a second target match in an insert-only Delta `MERGE`. The optimized writer appends the resolved rows atomically after the first check. It runs as a single writer. When Spark retries a committed batch, the same durable anti-join excludes those positions. The event ID, business key, quarantine, and lateness checks still use retained Silver history.

## Where the time went

On the larger tier, baseline p95 for the lookup phase was **5.79 s** and p95 for resolving rows and writing the sink was **8.26 s**. The corresponding optimized values were **5.97 s** and **6.27 s**. Lookup timing includes parsing and joins. The sink phase includes the within-batch ordering and write. Delta history reported zero `scanTimeMs` for the baselineâ€™s insert-only MERGEs. That counter did not quantify the match cost in this run. The phase timing covers both row resolution and the sink. The baseline used Deltaâ€™s insert-only match path, which normally uses an anti-join. [Insert-only MERGE execution](https://books.japila.pl/delta-lake-internals/commands/merge/InsertOnlyMergeExecutor/) The [raw results](evidence/silver-sustained-load.json) include batch sizes, history size before each batch, phase timings, Delta operation metrics, and resource samples.

The baselineâ€™s larger-tier batches started with **9,997 to 95,874** rows already in Silver. The optimized range was **9,997 to 105,088**. Spark coalesced incoming data into different micro-batch sizes. The timings therefore describe sustained workload behavior and the phase profile, with batch size available for interpretation. Event and lifecycle lookups and the frontier still read history. The measured ceiling was **110,022 total Silver positions** before the recovery drill.

## Correctness

Both runs produced identical hashes over Kafka position, event ID, fingerprint, disposition, and rejection reason at both tiers. Payment windows, distinct paying customers, and quality totals reconciled with the batch checks. After the optimized run, Spark exited after a committed Silver append and recovered with the same checkpoint query ID. Replaying **40** old Kafka records preserved Gold payment totals. All **20 unit tests passed**.

## Reproduce the pair

Use separate empty Compose projects and run the two variants sequentially. This experiment used Spark `local[4]`, a 2 GiB driver heap, a 3-second trigger, a 7,000-offset Bronze budget, and three Kafka partitions. Both runs used seeds 8101 and 8102, batches of 500 transactions, a target of 1,400 events/s, and a simulated clock of 1,200 transactions/s. The measured host used an AMD Ryzen 7 5800H with 16 Docker vCPUs and 6.70 GiB in the Docker VM.

For the baseline, take a separate copy of the source and reverse [the writer patch](evidence/silver-write-change.patch). Both variants keep the same phase instrumentation. Build and run each copy with its own project name. Rebuild before running the optimized copy so the local image tags use its source.

```sh
# Baseline in a separate copy
git apply --reverse docs/evidence/silver-write-change.patch
docker compose build
python ops/benchmark.py --profile sustained --project txintel-baseline --output review-evidence/baseline.json
docker compose -p txintel-baseline down

# Optimized in the current source
docker compose build
python ops/benchmark.py --profile sustained --project txintel-optimized --output review-evidence/optimized.json
docker compose -p txintel-optimized down
```

The recorded runs used the same Compose services and workload through Docker Desktopâ€™s Linux backend. The harness read cgroup resource counters and verified snapshots from the local Delta volume. The CLI profile uses Dockerâ€™s standard stats interface and runs the same workload through the same Silver and Gold code.
