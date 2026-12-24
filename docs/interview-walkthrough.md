# Interview demo walkthrough

Open the [48-second recording](evidence/demo.webm) to see the original business dashboard update during a real 916-event run. Open the populated [live dashboard](http://127.0.0.1:8511) or its [customer metric screenshot](evidence/paying-customers-dashboard.png) to see the new view. Use the steps below to demonstrate it with a nine-record fixture you can count by hand.

## 1. Start a separate demo project

Run these commands from the project directory in PowerShell. A fresh Compose project gives the fixture an independent Kafka topic, Delta volume, and set of checkpoints.

```powershell
# Run from the repository root, where compose.yaml is located.
$env:DASHBOARD_PORT = '8523'
$env:GRAFANA_PORT = '3023'
docker compose -p txintel-customers-demo up -d --build --wait --wait-timeout 300
docker compose -p txintel-customers-demo ps -a
```

The `topics` initializer exits after creating the topics. Kafka, the producer, Spark, Streamlit, Prometheus, and Grafana stay healthy. You can describe the transaction topic and its partitions before publishing.

```powershell
docker compose -p txintel-customers-demo exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --describe --topic transactions.v1
```

## 2. Publish and inspect the first two Kafka records

```powershell
docker compose -p txintel-customers-demo exec -T producer python -m txintel.fixture customers_seed
docker compose -p txintel-customers-demo exec -T dashboard python -m txintel.inspect_data --steps customers_seed
```

The fixtures are in [`fixtures/reference.json`](../fixtures/reference.json). Bronze preserves the Kafka positions and raw payloads. Silver assigns a disposition to each record. After both records appear and `paying_customers_match_batch` is true, find the count of **1** for Merchant A at 00:09. Alice has one successful payment at this point.

## 3. Send the second batch and compare the counts

```powershell
docker compose -p txintel-customers-demo exec -T producer python -m txintel.fixture customers
```

This sends seven more records. The transaction ID is the Kafka key, so the capture and refund for the same transaction go to the same partition. Silver marks the duplicate capture `EVENT_DUPLICATE`. Alice's second successful payment is a different transaction. It reaches the existing customer set and Alice still counts once in that window.

Open the [business dashboard](http://127.0.0.1:8523). Scroll to **Distinct paying customers per merchant** and pick `2025-01-01 00:09:00` UTC. The dashboard reads `gold_paying_customers`. Its customer window selector covers all currencies.

| Window start in UTC | Merchant | Expected customers | Reason |
| --- | --- | ---: | --- |
| 00:09 | `merchant-customer-a` | 2 | Alice pays in USD and EUR. Bob also pays. Chandra's only payment fails. Alice's refund preserves her original capture. |
| 00:09 | `merchant-customer-b` | 1 | Alice also pays this merchant. |
| 00:09 | `merchant-customer-c` | 0 | This window contains a failed payment. |
| 00:10 | `merchant-customer-a` | 1 | Alice pays again in a new window. |

Run the independent verifier after Spark commits the fixture.

```powershell
docker compose -p txintel-customers-demo exec -T dashboard python -m txintel.inspect_data --steps customers_seed customers
```

Look for nine Bronze and Silver records, `paying_customers_match_batch: true`, an empty `fixture_errors` array, and the four expected rows in `paying_customers_by_window`. The Spark query and Python oracle compute the metric independently. Grafana's [pipeline dashboard](http://127.0.0.1:3023/d/txintel-pipeline) shows the `gold_paying_customers` query alongside the other stages.

The equivalent Spark **batch** check is this SQL. Run it in a Delta-enabled Spark session if you want to verify the logic in SQL.

```sql
SELECT window(event_ts, '60 seconds').start AS window_start,
       merchant_id,
       COUNT(DISTINCT CASE WHEN event_type = 'PAYMENT_SUCCEEDED' THEN customer_id END) AS paying_customers
FROM delta.`/data/silver`
WHERE disposition = 'ACCEPTED'
  AND event_type IN ('PAYMENT_SUCCEEDED', 'PAYMENT_FAILED', 'REFUNDED')
GROUP BY window(event_ts, '60 seconds'), merchant_id
ORDER BY window_start, merchant_id;
```

## 4. Replay and explain what changes

```powershell
docker compose -p txintel-customers-demo exec -T producer python -m txintel.producer replay --target transactions.v1 --run-id customers-demo-replay
docker compose -p txintel-customers-demo exec -T dashboard python -m txintel.inspect_data --steps customers_seed customers --run-id customers-demo-replay
```

Wait for the verifier to reconcile. Bronze and Silver each reach 18 rows because the replay creates nine new Kafka positions. The selected replay has nine duplicates and the four customer counts are identical. Keep the [integration evidence](evidence/paying-customers.json) open when presenting the measured run. The test also exercised an intentional Spark exit after the customer-count commit and verified recovery on the same checkpoint. The evidence run used an existing seven-record Silver snapshot to exercise the upgrade, so its raw row totals include that history.

```powershell
docker compose -p txintel-customers-demo down
```

## 5. Explain the implementation in an interview

> I defined a paying customer as a unique customer ID with a successful capture at a merchant during a UTC event-time window. Spark consumes accepted Silver events, groups by merchant and minute, and maintains an exact set of paying customer IDs. Gold stores the size of that set. A watermark evicts old state, and the Delta sink upserts the full count by merchant and window. I used a hand-counted fixture, a separate batch oracle, and a Kafka replay to verify the behavior.

- **Why a separate Gold query?** The original sales grain includes currency. The customer grain crosses currencies and keeps its own checkpoint, so it can backfill retained Silver during an upgrade.
- **Why care about grain?** Alice appears at merchant A in two windows. Adding the window counts would count Alice twice across the longer period. Recalculate the distinct count at the requested grain.
- **What is the performance cost?** Exact sets use memory in proportion to distinct customers in open merchant windows. The watermark bounds state lifetime. For much higher cardinality, discuss approximate counting and its error tolerance with the metric owner.

Read [the stateful query](../txintel/streaming.py), [the independent oracle](../txintel/reference.py), and [the dashboard](../txintel/dashboard.py) in that order.
