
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

    def pop(self) -> dict | None:

        with self._lock:

            if self._reliable:
                return self._reliable.popleft()

            if self._latest:
                key = next(iter(self._latest))
                return self._latest.pop(key)

            return None

    def __len__(self) -> int:

        with self._lock:
            return len(self._latest) + len(self._reliable)
