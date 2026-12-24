"""Publish a deterministic transaction range and its cursor in one Kafka transaction."""

import argparse
import json
import os
import re
import time
from hashlib import sha256
from http.server import ThreadingHTTPServer
from threading import Lock
from urllib.request import Request, urlopen
from uuid import uuid4

from confluent_kafka import Consumer, KafkaError, KafkaException, Producer, TopicPartition
from prometheus_client import Counter, Gauge, Histogram

from txintel.contract import encode, parse_time, timestamp
from txintel.simulator import transaction
from txintel.telemetry import MetricsHandler, log


BROKER = os.getenv("KAFKA_BOOTSTRAP", "localhost:9092")
TOPIC = os.getenv("TRANSACTIONS_TOPIC", "transactions.v1")
PROGRESS = os.getenv("PROGRESS_TOPIC", "publication-progress.v1")
PORT = int(os.getenv("METRICS_PORT", "9100"))
PUBLISHED = Counter("txintel_published_events", "Committed application records")
RETRIES = Counter("txintel_producer_retries", "Retried Kafka operations", ["operation"])
FAILURES = Counter("txintel_producer_failures", "Failed publication requests")
ABORTS = Counter("txintel_producer_aborts", "Aborted Kafka transactions")
ACTIVE = Gauge("txintel_producer_active", "Publication currently running")
COMMIT_SECONDS = Histogram("txintel_producer_commit_seconds", "Kafka transaction commit duration")
PROCESS_STARTED = Gauge("txintel_producer_started_timestamp_seconds", "Producer server start time")
LOCK = Lock()


def retry(operation, action, seconds=80):
    deadline = time.monotonic() + seconds
    delay = 0.25
    while True:
        try:
            return action()
        except KafkaException as exc:
            error = exc.args[0]
            if not error.retriable() or error.txn_requires_abort() or time.monotonic() >= deadline:
                raise
            RETRIES.labels(operation).inc()
            log("kafka_retry", operation=operation, error=str(error))
            time.sleep(delay)
            delay = min(3, delay * 2)


def new_producer(transactional_id):
    producer = Producer({
        "bootstrap.servers": BROKER, "transactional.id": transactional_id,
        "enable.idempotence": True, "acks": "all", "partitioner": "murmur2_random",
        "linger.ms": 10, "compression.type": "zstd", "transaction.timeout.ms": 60000,
        "message.timeout.ms": 35000,
    })
    retry("init", lambda: producer.init_transactions(6))
    return producer


def new_reader():
    return Consumer({
        "bootstrap.servers": BROKER, "group.id": f"txintel-inspect-{uuid4()}",
        "isolation.level": "read_committed", "enable.auto.commit": False,
        "auto.offset.reset": "error", "enable.partition.eof": True,
    })


def read_cursor(key):
    reader = new_reader()
    result = None
    try:
        low, high = reader.get_watermark_offsets(TopicPartition(PROGRESS, 0), timeout=10)
        if low == high:
            return None
        reader.assign([TopicPartition(PROGRESS, 0, low)])
        deadline = time.monotonic() + 85
        while time.monotonic() < deadline:
            message = reader.poll(1)
            if message is None:
                continue
            error = message.error()
            if error and error.code() != KafkaError._PARTITION_EOF:
                raise KafkaException(error)
            if not error and message.offset() < high and message.key() == key:
                result = json.loads(message.value())
            if message.offset() >= high - int(not error):
                return result
        raise TimeoutError("publication cursor did not reach the captured high watermark")
    finally:
        reader.close()


def enqueue(producer, topic, key, value, headers, partition=-1):
    while True:
        try:
            producer.produce(topic, key=key, value=value, headers=headers, partition=partition)
            producer.poll(0)
            return
        except BufferError:
            producer.poll(0.1)


def commit_batch(producer, send):
    for attempt in range(6):
        producer.begin_transaction()
        try:
            send()
            with COMMIT_SECONDS.time():
                retry("commit", lambda: producer.commit_transaction(5))
            return
        except KafkaException as exc:
            if not exc.args[0].txn_requires_abort():
                raise
            retry("abort", lambda: producer.abort_transaction(5))
            ABORTS.inc()
            if attempt == 5:
                raise
            RETRIES.labels("transaction").inc()
            log("kafka_transaction_retry", attempt=attempt + 1, error=str(exc))


def publish(*, run_id, count, start, seed=42, scenario="normal", rate=0,
            clock_rate=5, batch_size=250, crash_at=None):
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,80}", run_id):
        raise ValueError("run_id must contain 1–80 letters, digits, underscores, or hyphens")
    if scenario not in {"normal", "peak", "exceptional"} or not (0 < batch_size <= 5000):
        raise ValueError("invalid scenario or transaction batch size")
    if not isinstance(rate, (int, float)) or not (0 <= rate < float("inf")):
        raise ValueError("rate must be a nonnegative finite event rate")
    if count <= 0 or clock_rate <= 0:
        raise ValueError("count and clock_rate must be positive")
    start = parse_time(start)
    identity = {"topic": TOPIC, "seed": seed, "count": count, "start": timestamp(start),
                "scenario": scenario, "clock_rate": clock_rate, "generator_version": 1}
    signature = sha256(encode(identity)).hexdigest()
    key = run_id.encode()
    started = time.monotonic()
    producer = new_producer(f"txintel-publish-{run_id}")
    cursor = read_cursor(key)
    if cursor and cursor["signature"] != signature:
        raise ValueError("run ID already belongs to a different scenario, topic, or range")
    first = cursor["next_transaction"] if cursor else 0
    committed = 0
    log("publish_started", run_id=run_id, resume_at=first, **identity)
    # Pace before the Kafka transaction so a slow workload cannot expire the transaction.
    if rate:
        batch_size = min(batch_size, max(1, int(rate)))
    for index in range(first, count, batch_size):
        end = min(index + batch_size, count)
        batch = [record for position in range(index, end)
                 for record in transaction(seed, position, start, scenario, clock_rate)]
        checkpoint = encode({"next_transaction": end, "signature": signature})
        if rate:
            budget = committed / rate - (time.monotonic() - started)
            if budget > 0:
                time.sleep(budget)

        def send():
            headers = [("run_id", key), ("published_ms", str(time.time_ns() // 1_000_000).encode())]
            for record in batch:
                enqueue(producer, TOPIC, record.key, record.value, headers)
            if crash_at is not None and index <= crash_at < end:
                if producer.flush(15):
                    raise TimeoutError("could not flush the fault-injection batch")
                log("injected_producer_exit", run_id=run_id, next_transaction=index, end=end)
                os._exit(73)
            enqueue(producer, PROGRESS, key, checkpoint, [], partition=0)

        commit_batch(producer, send)
        PUBLISHED.inc(len(batch))
        committed += len(batch)
    duration = time.monotonic() - started
    result = {"run_id": run_id, "resume_at": first, "transactions": count,
              "events_committed": committed, "duration_seconds": duration,
              "events_per_second": committed / duration}
    log("publish_finished", **result)
    return result


def replay(source, target, limit=None, run_id=None):
    """Copy a bounded read-committed snapshot without committing source offsets."""
    run_id = run_id or f"replay-{uuid4()}"
    reader = new_reader()
    producer = new_producer(f"txintel-replay-{run_id}")
    count = 0
    try:
        metadata = reader.list_topics(source, timeout=10).topics[source]
        if metadata.error:
            raise KafkaException(metadata.error)
        bounds = {p: reader.get_watermark_offsets(TopicPartition(source, p), timeout=10)
                  for p in sorted(metadata.partitions)}
        if any(low != high for low, high in bounds.values()):
            reader.assign([TopicPartition(source, p, low) for p, (low, high) in bounds.items()
                           if low < high])
        pending = {p for p, (low, high) in bounds.items() if low < high}
        batch = []

        def send():
            for item in batch:
                enqueue(producer, target, *item)

        deadline = time.monotonic() + 90
        while pending and (limit is None or count + len(batch) < limit):
            if time.monotonic() > deadline:
                raise TimeoutError("read-committed replay did not reach the captured end offsets")
            message = reader.poll(1)
            if message is None:
                continue
            partition, offset, error = message.partition(), message.offset(), message.error()
            if error and error.code() != KafkaError._PARTITION_EOF:
                raise KafkaException(error)
            if partition not in pending:
                continue
            high = bounds[partition][1]
            if not error and offset < high:
                headers = [(key, value) for key, value in (message.headers() or [])
                           if key not in {"published_ms", "replay_of", "run_id"}]
                headers.extend([("run_id", run_id.encode()),
                                ("replay_of", f"{source}/{partition}/{offset}".encode()),
                                ("published_ms", str(time.time_ns() // 1_000_000).encode())])
                batch.append((message.key(), message.value(), headers))
            if offset >= high - int(not error):
                pending.remove(partition)
            if len(batch) >= 250:
                commit_batch(producer, send)
                count += len(batch)
                batch.clear()
        if batch:
            commit_batch(producer, send)
            count += len(batch)
        result = {"source": source, "target": target, "records": count, "run_id": run_id,
                  "offset_bounds": bounds}
        log("replay_finished", **result)
        return result
    finally:
        reader.close()


class ProducerHandler(MetricsHandler):
    def do_POST(self):
        if self.path != "/publish":
            self.reply(404, b'{}')
            return
        size = int(self.headers.get("Content-Length", "0"))
        if not 0 < size <= 16384:
            self.reply(400, b'{"error":"invalid request size"}')
            return
        if not LOCK.acquire(blocking=False):
            self.reply(409, b'{"error":"publication already active"}')
            return
        ACTIVE.set(1)
        try:
            settings = json.loads(self.rfile.read(size))
            if settings.get("crash_at") is not None and os.getenv("ENABLE_PRODUCER_FAULTS") != "1":
                raise ValueError("producer failure injection is disabled")
            result = publish(**settings)
            self.reply(200, encode(result))
        except (ValueError, TypeError, KafkaException, TimeoutError) as exc:
            FAILURES.inc()
            log("publication_failed", error=str(exc))
            self.reply(422, encode({"error": str(exc)}))
        finally:
            ACTIVE.set(0)
            LOCK.release()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("serve")
    for name in ("publish", "direct"):
        command = commands.add_parser(name)
        command.add_argument("--run-id", required=True)
        command.add_argument("--start", required=True, help="ISO 8601 timestamp with timezone")
        command.add_argument("--count", type=int, default=500, help="number of transaction lifecycles")
        command.add_argument("--seed", type=int, default=42)
        command.add_argument("--scenario", choices=("normal", "peak", "exceptional"), default="normal")
        command.add_argument("--rate", type=float, default=0, help="approximate event rate, 0 for unpaced")
        command.add_argument("--clock-rate", type=int, default=5, help="simulated transactions per second")
        command.add_argument("--batch-size", type=int, default=250)
        command.add_argument("--crash-at", type=int)
    copy = commands.add_parser("replay")
    copy.add_argument("--source", default=TOPIC)
    copy.add_argument("--target", default="transactions.replay.v1")
    copy.add_argument("--limit", type=int)
    copy.add_argument("--run-id")
    options = vars(parser.parse_args())
    command = options.pop("command")
    if command == "serve":
        PROCESS_STARTED.set(time.time())
        ThreadingHTTPServer(("0.0.0.0", PORT), ProducerHandler).serve_forever()
    elif command == "direct":
        print(json.dumps(publish(**options)))
    elif command == "replay":
        print(json.dumps(replay(**options)))
    else:
        request = Request(f"http://127.0.0.1:{PORT}/publish", data=encode(options),
                          headers={"Content-Type": "application/json"})
        with urlopen(request, timeout=3600) as response:
            print(response.read().decode())


if __name__ == "__main__":
    main()
