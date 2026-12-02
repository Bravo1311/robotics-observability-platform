import json
from pathlib import Path
from collections import Counter

CONTRACTS_DIR = Path("/contracts")
LOG_PATH = Path("/data/events.jsonl")


def main():
    with (CONTRACTS_DIR / "topic_mapping.json").open() as file:
        mapping = json.load(file)

    expected = {}

    for path in (CONTRACTS_DIR / "examples").glob("*.json"):
        with path.open() as file:
            event = json.load(file)

        expected[event["event_id"]] = event

    received = set()
    topic_counts = Counter()
    seen_offsets = set()

    with LOG_PATH.open() as file:
        for line in file:
            record = json.loads(line)

            event = record["event"]

            if event is None:
                continue

            event_id = event.get("event_id")

            if event_id not in expected:
                continue

            expected_topic = mapping["events"][
                event["event_type"]
            ]["topic"]

            assert record["topic"] == expected_topic
            assert event == expected[event_id]

            location = (
                record["topic"],
                record["partition"],
                record["offset"],
            )

            if location in seen_offsets:
                print(f"[WARNING] Repeated record: {location}")

            seen_offsets.add(location)
            received.add(event_id)
            topic_counts[record["topic"]] += 1

    missing = expected.keys() - received

    assert not missing, f"Missing events: {missing}"

    for topic, count in sorted(topic_counts.items()):
        print(f"[PASS] {topic}: {count} records")

    print(f"[PASS] All {len(expected)} example events verified.")


if __name__ == "__main__":
    main()