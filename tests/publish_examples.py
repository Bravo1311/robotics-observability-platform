import json
import os
from pathlib import Path

from confluent_kafka import Producer


BROKERS = os.getenv("KAFKA_BROKERS", "redpanda:9092")

CONTRACTS_DIR = Path("/contracts")


def main():
    with (CONTRACTS_DIR / "topic_mapping.json").open() as file:
        mapping = json.load(file)

    producer = Producer({
        "bootstrap.servers": BROKERS,
        "acks": "all",
        "enable.idempotence": True,
        "message.timeout.ms": 10000,
    })

    errors = []

    def delivery_report(err, msg):
        if err is not None:
            errors.append(err)
            print(f"[ERROR] Delivery failed: {err}")
        else:
            print(
                f"[PUBLISHED] {msg.topic()} "
                f"partition={msg.partition()} "
                f"offset={msg.offset()}"
            )

    for path in sorted((CONTRACTS_DIR / "examples").glob("*.json")):

        with path.open() as file:
            event = json.load(file)

        topic = mapping["events"][event["event_type"]]["topic"]

        producer.produce(
            topic=topic,
            key=event["agent_id"],
            value=json.dumps(event),
            callback=delivery_report,
        )

        producer.poll(0)

    remaining = producer.flush(15)

    if remaining or errors:
        raise RuntimeError("Event publication failed")

    print("[TEST] All example events published successfully.")


if __name__ == "__main__":
    main()