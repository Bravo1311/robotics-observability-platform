
import json
from collections import deque
from pathlib import Path
from threading import Lock


class OutgoingBuffer:

    def __init__(
        self,
        mapping_path: str | Path,
        reliable_capacity: int = 256,
    ):

        if reliable_capacity <= 0:
            raise ValueError("Invalid buffer capacity")

        with Path(mapping_path).open() as file:
            mapping = json.load(file)

        self._policies = {
            event_type: config["buffer_policy"]
            for event_type, config
            in mapping["events"].items()
        }

        self._latest = {}
        self._reliable = deque()
        self._reliable_capacity = reliable_capacity
        self._reliable_turn = True

        self._lock = Lock()

    def put(self, event: dict) -> bool:

        event_type = event["event_type"]
        policy = self._policies[event_type]

        with self._lock:

            if policy == "latest":

                key = (
                    event["agent_id"],
                    event_type,
                )

                self._latest[key] = event
                return True

            if policy == "reliable":

                if len(self._reliable) >= self._reliable_capacity:
                    return False

                self._reliable.append(event)
                return True

            raise ValueError(
                f"Unsupported outgoing policy: {policy}"
            )

    def peek(self) -> dict | None:

        with self._lock:

            if self._reliable and (self._reliable_turn or not self._latest):
                return self._reliable[0]

            if self._latest:
                key = next(iter(self._latest))
                return self._latest[key]

            return None

    def acknowledge(self, event: dict) -> None:

        event_type = event["event_type"]
        policy = self._policies[event_type]

        with self._lock:

            if policy == "reliable":

                if self._reliable and self._reliable[0] is event:
                    self._reliable.popleft()

            elif policy == "latest":

                key = (
                    event["agent_id"],
                    event_type,
                )

                if self._latest.get(key) is event:
                    del self._latest[key]

            self._reliable_turn = (policy != "reliable")

    def discard_latest(self) -> int:

        with self._lock:
            discarded = len(self._latest)
            self._latest.clear()

            return discarded

    def __len__(self) -> int:

        with self._lock:
            return len(self._latest) + len(self._reliable)
