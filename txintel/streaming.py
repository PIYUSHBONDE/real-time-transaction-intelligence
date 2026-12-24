"""Kafka to Delta Structured Streaming queries and recovery hooks."""

import json
import os
import time
from datetime import timedelta
from pathlib import Path

from delta.tables import DeltaTable
from prometheus_client import Counter, Gauge
from pyspark import StorageLevel
from pyspark.sql import SparkSession, Window, functions as F, types as T
from pyspark.sql.streaming import StreamingQueryListener

from txintel.contract import FIELDS, decode
from txintel.telemetry import log, start_metrics


ROOT = Path(os.getenv("DATA_ROOT", "/data"))
TOPIC = os.getenv("TRANSACTIONS_TOPIC", "transactions.v1")
TRIGGER = int(os.getenv("TRIGGER_SECONDS", "3"))
LATENESS = int(os.getenv("LATENESS_SECONDS", "120"))
WINDOW = int(os.getenv("WINDOW_SECONDS", "60"))
STARTED = Gauge("txintel_spark_started_timestamp_seconds", "Spark driver start time")
HEALTH = Gauge("txintel_query_running", "Streaming query running", ["query"])
PROGRESS = Gauge("txintel_query_progress_timestamp_seconds", "Latest query progress timestamp", ["query"])
BATCH = Gauge("txintel_batch_duration_seconds", "Most recent micro-batch duration", ["query"])
RATE = Gauge("txintel_query_rows_per_second", "Most recent Spark processed row rate", ["query"])
INPUT = Counter("txintel_query_input_rows", "Source rows reported by completed batches", ["query"])
DROPPED = Counter("txintel_gold_watermark_drops", "Spark rows dropped by Gold watermark")
LAG = Gauge("txintel_kafka_offset_lag", "Kafka latest minus end offset reported by Spark")
STATE = Gauge("txintel_state_rows", "Rows in streaming aggregation state", ["query"])
STATE_BYTES = Gauge("txintel_state_bytes", "State store memory reported by Spark", ["query"])
QUALITY = Gauge("txintel_quality_records", "Durable Silver disposition totals", ["disposition", "reason"])
LATENCY = Gauge("txintel_silver_batch_max_latency_seconds", "Largest publish-to-Silver delay in the last nonempty Silver batch")


def path(table):
    return str(ROOT / table)


def spark_session():
    return (SparkSession.builder.appName("transaction-intelligence")
            .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
            .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.shuffle.partitions", os.getenv("SHUFFLE_PARTITIONS", "4"))
            .config("spark.databricks.delta.snapshotPartitions", 2)
            .config("spark.sql.streaming.metricsEnabled", "true")
            .config("spark.sql.adaptive.enabled", "false")
            .config("spark.ui.enabled", "false")
            .getOrCreate())


class ProgressListener(StreamingQueryListener):
    def onQueryStarted(self, event):
        HEALTH.labels(event.name).set(1)
        PROGRESS.labels(event.name).set(time.time())
        log("query_started", query=event.name, id=event.id, run_id=event.runId)

    def onQueryProgress(self, event):
        progress = json.loads(event.progress.json)
        query = progress["name"]
        state = progress["stateOperators"]
        PROGRESS.labels(query).set(time.time())
        BATCH.labels(query).set(progress["durationMs"].get("triggerExecution", 0) / 1000)
        RATE.labels(query).set(progress["processedRowsPerSecond"])
        INPUT.labels(query).inc(progress["numInputRows"])
        STATE.labels(query).set(sum(item["numRowsTotal"] for item in state))
        STATE_BYTES.labels(query).set(sum(item["memoryUsedBytes"] for item in state))
        if query in {"gold_windows", "gold_paying_customers"}:
            DROPPED.inc(sum(item["numRowsDroppedByWatermark"] for item in state))
        if query == "bronze":
            source = progress["sources"][0]
            latest, end = source.get("latestOffset"), source.get("endOffset")
            if isinstance(latest, dict) and isinstance(end, dict):
                LAG.set(sum(max(0, offset - end.get(topic, {}).get(partition, offset))
                            for topic, partitions in latest.items() for partition, offset in partitions.items()))
        if progress["numInputRows"] or state:
            log("spark_progress", **progress)

    def onQueryTerminated(self, event):
        log("query_terminated", id=event.id, exception=event.exception)

    def onQueryIdle(self, _event):
        pass


def bronze_source(spark):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
           .option("subscribe", TOPIC).option("startingOffsets", "earliest")
           .option("kafka.isolation.level", "read_committed").option("failOnDataLoss", "true")
           .option("includeHeaders", "true")
           .option("maxOffsetsPerTrigger", os.getenv("MAX_OFFSETS_PER_TRIGGER", "20000"))
           .load())
    column = F.col
    # Preserve the original header array and select the last value when a foreign producer repeats a header.
    run = F.element_at(F.filter("headers", lambda item: item["key"] == "run_id"), -1)["value"]
    published = F.element_at(F.filter("headers", lambda item: item["key"] == "published_ms"), -1)["value"]
    return raw.select(
        "topic", "partition", "offset", "headers", F.concat_ws("/", "topic", "partition", "offset").alias("source_id"),
        column("key").alias("raw_key"), column("value").alias("raw_payload"), column("timestamp").alias("broker_ts"),
        column("timestampType").alias("broker_timestamp_type"), F.current_timestamp().alias("ingested_at"),
        run.cast("string").alias("run_id"), published.cast("string").alias("published_header"),
        F.get_json_object(column("value").cast("string"), "$.schema_version").alias("source_schema_version"),
    )


EVENT_SCHEMA = T.StructType([
    T.StructField(field, {"amount_minor": T.LongType(), "schema_version": T.IntegerType()}
                  .get(field, T.StringType())) for field in FIELDS
])
PARSE_SCHEMA = T.StructType([T.StructField("event", EVENT_SCHEMA), T.StructField("error", T.StringType())])


@F.udf(PARSE_SCHEMA)
def parse_event(payload):
    return decode(payload)


def initialize(spark, table, frame):
    if not DeltaTable.isDeltaTable(spark, path(table)):
        frame.limit(0).write.format("delta").mode("ignore").save(path(table))


def parsed_bronze(frame):
    return (frame.withColumn("parsed", parse_event("raw_payload"))
            .select("source_id", "topic", "partition", "offset", "broker_ts", "ingested_at", "run_id",
                    "source_schema_version", "raw_key", "parsed.event.*", F.col("parsed.error").alias("error"),
                    F.expr("try_cast(published_header as bigint)").alias("published_ms"))
            .withColumn("event_ts", F.to_timestamp("event_ts"))
            .withColumn("business_slot", F.when(F.col("event_type").isin("PAYMENT_SUCCEEDED", "PAYMENT_FAILED"),
                                                F.lit("OUTCOME")).otherwise(F.col("event_type")))
            .withColumn("event_status", F.coalesce("status", "event_type"))
            .withColumn("status_rank", F.when(F.col("event_type") == "REFUNDED", 4)
                        .when(F.col("business_slot") == "OUTCOME", 3)
                        .when(F.col("event_type") == "STATUS_CHANGED", 2)
                        .when(F.col("event_type") == "AUTHORIZED", 1))
            .withColumn("fingerprint", F.sha2(F.to_json(F.struct(*FIELDS)), 256)))


def ledger_columns(frame):
    return frame.drop("raw_key", "error").withColumns({
        "disposition": F.lit(None).cast("string"), "reason": F.lit(None).cast("string"),
        "frontier_ts": F.lit(None).cast("timestamp"), "processed_at": F.lit(None).cast("timestamp"),
    })


def inject_fault(stage, batch_id):
    filename = ROOT / "control" / f"{stage}.once"
    if filename.is_file():
        filename.rename(filename.with_suffix(".fired"))
        log("injected_spark_exit_after_commit", stage=stage, batch_id=batch_id)
        os._exit(74)


def classify(spark, input_batch):
    ledger = spark.read.format("delta").load(path("silver"))
    accepted = ledger.where("disposition = 'ACCEPTED'")
    ids = accepted.select("event_id", F.col("fingerprint").alias("prior_fingerprint"))
    slots = accepted.select("transaction_id", "business_slot", F.col("source_id").alias("prior_slot"))
    return (parsed_bronze(input_batch.join(ledger.select("source_id"), "source_id", "left_anti"))
            .join(ids, "event_id", "left").join(slots, ["transaction_id", "business_slot"], "left")
            .withColumn("reason", F.coalesce(
                "error",
                F.when(~F.col("raw_key").cast("string").eqNullSafe(F.col("transaction_id")), "KEY_MISMATCH"),
                F.when(F.col("event_ts") > F.expr("broker_ts + INTERVAL 5 MINUTES"), "FUTURE_EVENT"),
                F.when(F.col("prior_fingerprint") == F.col("fingerprint"), "EVENT_DUPLICATE"),
                F.when(F.col("prior_fingerprint").isNotNull(), "EVENT_ID_CONFLICT"),
                F.when(F.col("prior_slot").isNotNull(), "LIFECYCLE_CONFLICT"),
            )))


def choose_first(frame, fields, duplicate_reason):
    identity = F.when(F.col("reason").isNotNull(), F.col("source_id"))
    order = Window.partitionBy(*fields, identity).orderBy("topic", "partition", "offset")
    return (frame.withColumns({"ordinal": F.row_number().over(order),
                               "first_fingerprint": F.first("fingerprint").over(order)})
            .withColumn("reason", F.coalesce("reason", F.when(F.col("ordinal") > 1, duplicate_reason)))
            .drop("ordinal", "first_fingerprint"))


def silver_writer(spark):
    def write(batch, batch_id):
        lookup_started = time.perf_counter()
        staged = classify(spark, batch).persist(StorageLevel.MEMORY_AND_DISK)
        try:
            summary = staged.agg(F.count("*").alias("count"),
                                 F.max(F.when(F.col("reason").isNull(), F.col("event_ts"))).alias("incoming"),
                                 F.min("published_ms").alias("oldest_publication")).first()
            if not summary["count"]:
                return
            lookup_seconds = time.perf_counter() - lookup_started
            frontier_started = time.perf_counter()
            previous = spark.read.format("delta").load(path("silver")).agg(F.max("frontier_ts")).first()[0]
            frontier_seconds = time.perf_counter() - frontier_started
            frontier = max(filter(None, (previous, summary["incoming"])), default=None)
            cutoff = frontier - timedelta(seconds=LATENESS) if frontier else None
            eligible = staged.withColumn("reason", F.coalesce(
                "reason", F.when(F.col("event_ts") <= F.lit(cutoff).cast("timestamp"), "TOO_LATE")))
            event_repeat = F.when(F.col("first_fingerprint") == F.col("fingerprint"), "EVENT_DUPLICATE").otherwise("EVENT_ID_CONFLICT")
            unique_events = choose_first(eligible, ["event_id"], event_repeat)
            resolved = choose_first(unique_events, ["transaction_id", "business_slot"], F.lit("LIFECYCLE_CONFLICT"))
            output = (resolved.drop("prior_fingerprint", "prior_slot", "raw_key", "error")
                      .withColumns({
                          "disposition": F.when(F.col("reason").isNull(), "ACCEPTED")
                          .when(F.col("reason") == "EVENT_DUPLICATE", "DUPLICATE")
                          .when(F.col("reason") == "TOO_LATE", "LATE").otherwise("QUARANTINED"),
                          "frontier_ts": F.lit(frontier).cast("timestamp"), "processed_at": F.current_timestamp(),
                      }))
            sink_started = time.perf_counter()
            # The sole Silver writer has already excluded every committed source position.
            # An interrupted append commits the complete batch or none of it. A retried
            # batch applies the same ledger lookup before writing any new positions.
            output.write.format("delta").mode("append").save(path("silver"))
            if summary["oldest_publication"] is not None:
                LATENCY.set(max(0, time.time() - summary["oldest_publication"] / 1000))
            log("silver_commit", batch_id=batch_id, rows=summary["count"], admission_frontier=frontier,
                lookup_seconds=lookup_seconds, frontier_seconds=frontier_seconds,
                resolve_and_sink_seconds=time.perf_counter() - sink_started)
            inject_fault("silver", batch_id)
        finally:
            staged.unpersist()

    return write


def aggregates(events):
    kind = F.col("event_type")
    amount = F.col("amount_minor").cast("decimal(28,0)")
    return (events.groupBy(F.window("event_ts", f"{WINDOW} seconds"), "merchant_id", "currency")
            .agg(
                F.count(F.when(kind == "PAYMENT_SUCCEEDED", 1)).alias("successes"),
                F.count(F.when(kind == "PAYMENT_FAILED", 1)).alias("failures"),
                F.count(F.when(kind == "REFUNDED", 1)).alias("refunds"),
                F.sum(F.when(kind == "PAYMENT_SUCCEEDED", amount).otherwise(0)).alias("gross_minor"),
                F.sum(F.when(kind == "REFUNDED", amount).otherwise(0)).alias("refund_minor"),
            ).select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                     "merchant_id", "currency", "successes", "failures", "refunds", "gross_minor", "refund_minor"))


def add_metrics(frame):
    outcomes = F.col("successes") + F.col("failures")
    return frame.withColumns({
        "transaction_count": outcomes,
        "net_minor": F.col("gross_minor") - F.col("refund_minor"),
        "success_rate": F.try_divide("successes", outcomes),
        "failure_rate": F.try_divide("failures", outcomes),
        "refund_rate": F.try_divide("refunds", "successes"),
        "anomaly": F.when((outcomes >= 10) & (F.col("failures") * 5 >= outcomes), "ELEVATED_FAILURE_RATE")
        .when((F.col("refunds") >= 3) & (F.col("refunds") * 4 >= F.col("successes")), "ELEVATED_REFUND_ACTIVITY"),
        "updated_at": F.current_timestamp(),
    })


def business_events(frame):
    return frame.where("disposition = 'ACCEPTED' AND event_type IN ('PAYMENT_SUCCEEDED', 'PAYMENT_FAILED', 'REFUNDED')")


def paying_customer_counts(events):
    paying_customer = F.when(F.col("event_type") == "PAYMENT_SUCCEEDED", F.col("customer_id"))
    return (events.groupBy(F.window("event_ts", f"{WINDOW} seconds"), "merchant_id")
            .agg(F.size(F.collect_set(paying_customer)).alias("paying_customers"))
            .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
                    "merchant_id", "paying_customers"))


def quality(frame):
    return frame.withColumn("reason", F.coalesce("reason", F.lit("OK"))).groupBy("disposition", "reason").count()


def merge_writer(spark, table_name, keys):
    table = DeltaTable.forPath(spark, path(table_name))
    condition = " AND ".join(f"target.{key} = source.{key}" for key in keys)

    def write(batch, batch_id):
        batch = batch.persist(StorageLevel.MEMORY_AND_DISK)
        try:
            updated = batch if table_name == "gold_windows" else batch.withColumn("updated_at", F.current_timestamp())
            # Fully consume each stateful output batch, including a no-data watermark advance.
            if not batch.count():
                return
            (table.alias("target").merge(updated.alias("source"), condition)
             .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
            if table_name == "gold_quality":
                for row in batch.collect():
                    QUALITY.labels(row.disposition, row.reason).set(row["count"])
            inject_fault(table_name, batch_id)
        finally:
            batch.unpersist()

    return write


def start_query(frame, name, writer=None):
    output = (frame.writeStream.queryName(name)
              .option("checkpointLocation", path(f"checkpoints/{name}"))
              .trigger(processingTime=f"{TRIGGER} seconds"))
    if writer:
        mode = "append" if name == "silver" else "update"
        return output.outputMode(mode).foreachBatch(writer).start()
    return output.format("delta").outputMode("append").start(path(name))


def main():
    if min(LATENESS, TRIGGER, WINDOW) <= 0:
        raise ValueError("lateness, trigger and window must be positive")
    spark = spark_session()
    spark.sparkContext.setLogLevel("WARN")
    spark.streams.addListener(ProgressListener())
    raw = bronze_source(spark)
    initialize(spark, "bronze", spark.createDataFrame([], raw.schema))
    bronze = spark.read.format("delta").load(path("bronze"))
    initialize(spark, "silver", ledger_columns(parsed_bronze(bronze)))
    ledger = spark.read.format("delta").load(path("silver"))
    ledger_business_events = business_events(ledger)
    initialize(spark, "gold_windows", add_metrics(aggregates(ledger_business_events)))
    initialize(spark, "gold_paying_customers",
               paying_customer_counts(ledger_business_events).withColumn("updated_at", F.current_timestamp()))
    initialize(spark, "gold_quality", quality(ledger).withColumn("updated_at", F.current_timestamp()))
    for row in spark.read.format("delta").load(path("gold_quality")).collect():
        QUALITY.labels(row.disposition, row.reason).set(row["count"])

    bronze_stream = spark.readStream.format("delta").load(path("bronze"))
    ledger_stream = spark.readStream.format("delta").load(path("silver"))
    ordered_ledger = spark.readStream.format("delta").option("withEventTimeOrder", "true").load(path("silver"))
    timed_events = business_events(ordered_ledger).withWatermark("event_ts", f"{LATENESS} seconds")
    windows = add_metrics(aggregates(timed_events))
    paying_customers = paying_customer_counts(timed_events)

    queries = [start_query(raw, "bronze"), start_query(bronze_stream, "silver", silver_writer(spark)),
               start_query(windows, "gold_windows", merge_writer(spark, "gold_windows", ("window_start", "merchant_id", "currency"))),
               start_query(quality(ledger_stream), "gold_quality", merge_writer(spark, "gold_quality", ("disposition", "reason"))),
               start_query(paying_customers, "gold_paying_customers",
                           merge_writer(spark, "gold_paying_customers", ("window_start", "merchant_id")))]
    STARTED.set(time.time())
    metrics = start_metrics(int(os.getenv("METRICS_PORT", "9101")))
    try:
        spark.streams.awaitAnyTermination()
    finally:
        for query in queries:
            HEALTH.labels(query.name).set(0)
        metrics.shutdown()
        spark.stop()


if __name__ == "__main__":
    main()
