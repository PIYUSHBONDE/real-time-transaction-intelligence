"""Publish the committed reference fixture through Kafka."""

import argparse
import json
import time
from pathlib import Path

from txintel.contract import encode
from txintel.producer import TOPIC, commit_batch, enqueue, new_producer


FIXTURE = Path(__file__).resolve().parents[1] / "fixtures/reference.json"


def main():
    steps = json.loads(FIXTURE.read_text())
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=steps)
    step = parser.parse_args().step
    producer = new_producer(f"txintel-fixture-{step}")
    run = f"fixture-{step}"

    def send():
        published = str(time.time_ns() // 1_000_000).encode()
        for row in steps[step]:
            value = row["raw"].encode() if "raw" in row else encode(row["payload"])
            headers = [("run_id", run.encode()), ("case_id", row["case"].encode()), ("published_ms", published)]
            enqueue(producer, TOPIC, row["key"].encode(), value, headers)

    commit_batch(producer, send)
    print(json.dumps({"run_id": run, "events_committed": len(steps[step])}))


if __name__ == "__main__":
    main()
