# Event contract and metric definitions

## Transaction events

The [v1 JSON Schema](../schemas/transaction-v1.json) defines a closed contract. The parser rejects duplicate JSON keys, invalid UTF-8, non-finite numbers, non-integer money, impossible calendar dates, unsupported versions, and keys that differ from payload transaction IDs. Producers send each event with its original lowercase UUID transaction ID as the UTF-8 Kafka key. `event_ts` is UTC with millisecond precision. USD, EUR, and GBP amounts are positive integer cents. Spark uses decimal arithmetic for monetary totals. A refund’s signed effect is applied in Gold.

| Event | Amount and lifecycle meaning |
| --- | --- |
| `AUTHORIZED` | Approved authorization amount. Establishes the authorized status. |
| `STATUS_CHANGED` | Transaction amount during review. `status` must be `PENDING_REVIEW`. |
| `PAYMENT_SUCCEEDED` | Captured amount. Occupies the singular payment outcome slot. |
| `PAYMENT_FAILED` | Attempted amount. Occupies the same outcome slot. |
| `REFUNDED` | Refund amount. Occupies the singular refund slot. |

One event per transaction and lifecycle slot is supported, including at most one payment outcome and one refund. This event ledger admits an outcome or refund before authorization and records each event at its own event time. It does not require a prior settled payment to admit a refund. The simulator produces full refunds on successful payments. Reconciliation of partial or orphan refunds against a settlement system would require a broader contract.

## Bronze and Silver

Bronze identifies each record by `topic/partition/offset` and retains the original nullable key, value, header array, source schema-version text, broker timestamp and timestamp type, and Spark ingestion time. The producer includes `run_id` and `published_ms`. A retained Kafka replay adds `replay_of` and a new send timestamp. The Silver ledger uses the same source ID to link any disposition back to Bronze and includes parsed fields, timestamps, status, content fingerprint, persisted admission frontier, and reason.

- `ACCEPTED` records are the sole inputs to business aggregation. A repeated fingerprint under an accepted event ID is `DUPLICATE`. A changed fingerprint or second event in an occupied business slot is `QUARANTINED`.
- Structurally invalid, unsupported, key-mismatched, and more than five minutes future-dated events are `QUARANTINED`. A missing key causes `KEY_MISMATCH` when the payload is valid.
- The Silver event-time frontier advances to the greater of its durable prior value and the maximum timestamp in the current eligible micro-batch. A candidate at or before `frontier - LATENESS_SECONDS` is `LATE`. Previously accepted event IDs and slots are checked before lateness. Within the remaining batch, the earliest Kafka position wins each event ID or lifecycle slot. The stable sort uses topic, partition, and offset, with transaction-level ordering supplied by Kafka partitioning.
- Excessively delayed inputs stay available in Bronze and Silver. Normal replay retains their existing admission policy. To reconsider historical timing on separate data, route retained records to an isolated topic and build with a deliberate, larger lateness window or use a controlled batch reconstruction from Bronze.
- Purging the Silver ledger also removes its durable deduplication history. Spark’s Gold state can expire independently without forgetting an accepted event ID. Existing checkpoints must be kept with their matching sinks.

Determine current status from accepted Silver rows by ranking refund, payment outcome, pending review, and authorization in that order. Event time and source ID break ties within a rank. This preserves a refunded status when a delayed review or capture arrives. Spark SQL example for a session configured with Delta:

```sql
SELECT transaction_id, event_status, event_ts
FROM (
    SELECT *, ROW_NUMBER() OVER (
        PARTITION BY transaction_id ORDER BY status_rank DESC, event_ts DESC, source_id DESC
    ) AS position
    FROM delta.`/data/silver`
    WHERE disposition = 'ACCEPTED'
)
WHERE position = 1;
```

## Gold

| Field | Definition per UTC tumbling event-time window, merchant, and currency |
| --- | --- |
| `successes`, `failures` | Accepted successful and failed payment outcomes, respectively. |
| `transaction_count` | Successful plus failed outcomes. Authorization, review, and refund records contribute zero. |
| `gross_minor` | Sum of captured payment amounts. |
| `refunds`, `refund_minor` | Refund event count and refund amounts attributed to the refund event’s window. |
| `net_minor` | Captured amount minus refund amount. It may be negative when prior windows contained the captures. |
| `success_rate`, `failure_rate` | The corresponding outcome count divided by total outcomes. Undefined denominators yield null. |
| `refund_rate` | Refund event count divided by successful payment count in the same window. This period ratio can exceed 100%. |
| `anomaly` | `ELEVATED_FAILURE_RATE` at 10 or more outcomes and at least 20% failures. Otherwise `ELEVATED_REFUND_ACTIVITY` at three or more refunds and refunds at least 25% of successes, including refund-only windows. |
| `updated_at` | Time Spark calculated the latest committed row. Open windows remain provisional until the watermark passes their end. |

`gold_paying_customers` stores one exact count per UTC event-time window and merchant. A customer counts once when at least one accepted `PAYMENT_SUCCEEDED` event for that customer and merchant falls in the window. All currencies contribute to the same customer set. Refunds leave the capture in its original window. A merchant window with only failed payments or refunds has zero paying customers. Customer IDs remain in Silver and Spark state. The published Gold rows contain the counts. For a longer time range, calculate the distinct set at the requested grain because a customer can appear in several windows.

Gold quality totals group the complete Silver ledger by disposition and reason. They include accepted records as `OK`. The three Gold streams advance on independent checkpoints, so their timestamps can differ. Streamlit shows the newest timestamp and selects one currency for monetary totals. The customer view has a separate UTC window selector and covers all currencies.
