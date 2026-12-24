# Correctness and failure recovery results

The real Docker Compose stack ran Kafka, Spark Structured Streaming, and Delta Lake. All **19 unit tests passed** in the producer image on both runs. The pinned-image [test output](evidence/unit-tests.txt) is included. The authored 17-record fixture covered an out-of-order authorization, late refunds and outcomes, watermark-boundary rejection, malformed JSON, schema violations, a repeated event ID with altered content, and conflicting payment outcomes. The observed dispositions matched its hand-authored expectations. Gold windows matched a separate Python batch calculation using integer monetary arithmetic. Spark evicted two Gold state rows and reported zero Gold watermark drops.

## Recovery drills

| Failure or replay | Expected behavior | Actual observation |
| --- | --- | --- |
| Producer interrupted after flushing data and before committing the Kafka transaction | Abort or fence the open transaction. Resume from the last broker-committed cursor. | Resumed at transaction 20 in 10.06 s. All 175 expected event IDs were accepted once. No events from the aborted batch leaked into Bronze. |
| Spark interrupted after a Silver commit and before checkpoint acknowledgement | Restart the same checkpoint, skip already committed source positions, and complete Gold. | The driver restarted with the same query IDs and fresh run IDs. Gold and quality totals reconciled in 117.28 s. All 17 fixture records had one Silver disposition per source position. |
| Spark killed while producer recovery was in progress | Restart on the existing checkpoint and consume committed records that accumulated while the driver was down. | SIGKILL, producer resume, and Silver/Gold catch-up completed in 172.64 s combined. All 175 expected records were accepted and Gold matched batch. |
| Broker temporarily unavailable | Retry publication initialization, resume when the broker returns, and reconcile the committed data. | Five observed init retries. All 63 expected events were committed and independently matched by ID. The drill reconciled in 73.02 s. |
| Retained Kafka records republished to the same input | Preserve the new Kafka positions in Bronze. Reject already accepted business events and leave Gold unchanged. | Replayed 255 committed records. Bronze and Silver each ended at 510 rows with unique Kafka positions. The replay yielded 248 duplicates, 2 late records, 5 quarantined records, and zero newly accepted records. Gold still matched batch. |

Recovery timings use the elapsed interval from the failure action or preparation of the faulting input to the relevant checkpoint or verified output. The combined SIGKILL and producer timing includes both services and verification polling. In the replay drill the largest publication-to-Silver processing timestamp interval was approximately 8.0 seconds.

## Delivery scope

The Kafka producer commits publication data and its cursor atomically on the same broker. Bronze consumes committed records and resumes from its matching checkpoint. Silver merges by the immutable Kafka position and deduplicates accepted event and lifecycle keys across Gold state expiry. Gold writes absolute, keyed aggregate updates. Evidence covers these invariants under the observed single-writer local drills. Delta tables have independent commit boundaries, and the single Kafka broker and local Delta volumes remain durability dependencies.

The original verification runner was interrupted during a workspace move. The [validation report](evidence/validation.json) was reconstructed from its printed timings, copied Delta snapshots, and original service logs. The repeated checks matched actual event IDs, Silver dispositions, Gold amounts, and stable checkpoint IDs. See the [producer log](evidence/producer-validation.jsonl) and [Spark progress log](evidence/spark-validation.jsonl).

## Clean deployment

A separate Compose project started from the project source with all six services healthy. It published the seven-record initial fixture. Bronze and Silver each held seven unique positions, Gold and quality totals matched the reference, and the USD window held one success, one failure, and USD 10.00 captured. The [startup and reconciliation evidence](evidence/d-drive-smoke.json) records the temporary stack's health. The direct Linux engine startup used for this check did not attach Docker Desktop's Windows localhost forwarding to the temporary test ports. The populated demo's standard Docker Desktop ports remained reachable.
