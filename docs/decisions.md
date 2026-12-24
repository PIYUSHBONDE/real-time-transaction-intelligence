# Architecture decisions

## 001 · Transactional publication and durable cursors

Use a compacted Kafka topic with one cursor per publication run. Produce the next transaction index in the same Kafka transaction as its records. On startup, initialize the stable transactional producer ID to fence the previous instance, then read the committed cursor. This avoids a local cursor write racing Kafka’s commit result. Consumers use `read_committed`. The guarantee covers one immutable run identity on the same broker and progress topic. A single local broker has no replica failover and broker-volume loss can lose both data and cursors.

## 002 · Versioned contracts in the repository

Keep JSON Schema in source control and validate the same published contract in Silver. A Schema Registry would centralize compatibility checks for multiple teams and independently deployed producers. One simulator, a single accepted schema, and an explicit unsupported-version path keep the local demo reproducible with fewer services. Add schema readers and compatibility fixtures before accepting a second version.

## 003 · One immutable Silver ledger

Store accepted and rejected dispositions in one Delta transaction. A separate physical quarantine sink would introduce a cross-table commit gap. Query `disposition IN ('QUARANTINED', 'LATE')` for investigation. Keep the durable source position, accepted event and lifecycle keys, and admission frontier in the ledger. The sole Silver writer checks the full ledger for committed source positions before atomically appending new rows. A retry following a committed batch finds those positions. Historical source positions, accepted event IDs, and lifecycle keys remain durable. Running multiple Silver writers against a ledger would require coordination around the read and commit. The existing history lookups still scan projected ledger columns.

## 004 · Stateful, absolute Gold upserts

Use Spark’s native event-time window aggregation and watermark in update mode. The Gold writer merges absolute aggregate rows by window, merchant, and currency. The stateful quality query merges absolute disposition totals. The paying-customer query uses a separate checkpoint and Gold sink keyed by window and merchant. It calculates the size of the exact set of successful customer IDs and writes the count. A separate state store lets an upgrade backfill from retained Silver without changing the existing windows' state schema. The memory cost rises with distinct customers in open merchant windows. Retries do not add the same aggregate twice. Readers see per-table atomic snapshots. Coordinating several tables into one atomically visible snapshot would require a separate publication protocol.

## 005 · Local service and version choices

Kafka 3.9.2 runs in single-node KRaft mode. Spark and its Kafka connector use 3.5.7 with Scala 2.12, Python 3.11.15, and Java 17. Delta Lake 3.3.2 supports Spark 3.5.x. The image fetches resolved Maven dependencies at build time. Delta-rs 1.2.1 reads the default Delta protocol from Streamlit 1.51.0 with Arrow 21.0.0. Keep Spark-only Delta table features disabled unless verified with the reader. Use local mode and named volumes so capture and recovery evidence fit one machine.

References include the [Kafka image guide](https://kafka.apache.org/39/getting-started/docker/), [Delta Lake compatibility matrix](https://docs.delta.io/releases/), [Delta streaming and initial snapshot ordering](https://docs.delta.io/delta-streaming/), and [Confluent Python transactional producer documentation](https://docs.confluent.io/platform/8.1/clients/confluent-kafka-python/html/index.html).
