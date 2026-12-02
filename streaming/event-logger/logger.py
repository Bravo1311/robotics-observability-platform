
import json
import os
import signal
from pathlib import Path

from confluent_kafka import Consumer, KafkaException


BROKERS = os.getenv("KAFKA_BROKERS", "redpanda:9092")
GROUP_ID = os.getenv("CONSUMER_GROUP", "fleet-logger")

MAPPING_PATH = Path("/contracts/topic_mapping.json")
LOG_PATH = Path("/data/events.jsonl")

running = True


def shutdown(signum, frame):
    global running
    running = False


def load_topics():
    with MAPPING_PATH.open() as file:
        mapping = json.load(file)

    return sorted({
        config["topic"]
        for config in mapping["events"].values()
    })


def main():
    signal.signal(signal.SIGTERM, shutdown)
    signal.signal(signal.SIGINT, shutdown)

    topics = load_topics()

    consumer = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
    })

    consumer.subscribe(topics)

    print(f"[LOGGER] Subscribed to {topics}")

    try:
        with LOG_PATH.open("a", encoding="utf-8") as file:
            while running:
                msg = consumer.poll(1.0)

                if msg is None:
                    continue

                if msg.error():
                    raise KafkaException(msg.error())

                raw = msg.value()

                record = {
                    "topic": msg.topic(),
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                }

                try:
                    record["event"] = json.loads(raw)
                except (ValueError, TypeError):
                    record["event"] = None
                    record["raw_hex"] = (
                        raw.hex() if raw is not None else None
                    )

                file.write(json.dumps(record) + "\n")
                file.flush()
                os.fsync(file.fileno())

                offsets = consumer.commit(
                    message=msg,
                    asynchronous=False
                )

                for offset in offsets:
                    if offset.error is not None:
                        raise KafkaException(offset.error)

    finally:
        consumer.close()
        print("[LOGGER] Consumer closed")


if __name__ == "__main__":
    main()
