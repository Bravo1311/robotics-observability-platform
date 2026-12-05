"""Buffer between the ROS thread, which produces events, and the network
thread, which sends them.

Each event type has a buffer policy, read from ``topic_mapping.json``:

* ``latest``: measurements such as position or battery. Only the newest
  value matters, so a new event replaces any unsent older one of the same
  type. Memory use is bounded by the number of event types.
* ``reliable``: discrete events such as status changes. Every one matters,
  so they wait in a bounded FIFO queue. When it is full, new events are
  refused rather than old ones dropped, and the caller decides what to do.

Sending is two-step: ``peek()`` returns the next event without removing
it, and ``acknowledge()`` removes it once sent. An event whose send fails
therefore stays in the buffer for the next connection.

All methods are thread-safe. The lock is held only for in-memory work,
never during network I/O.
"""

import json
from collections import deque
from pathlib import Path
from threading import Lock


class OutgoingBuffer:
    """Thread-safe store of events waiting to be sent."""

    def __init__(
        self,
        mapping_path: str | Path,
        reliable_capacity: int = 256,
    ):
        """
        Args:
            mapping_path: Path to ``topic_mapping.json``.
            reliable_capacity: Maximum number of queued reliable events.
        """

        if reliable_capacity <= 0:
            raise ValueError("Invalid buffer capacity")

        with Path(mapping_path).open() as file:
            mapping = json.load(file)

        # event_type -> "latest" | "reliable"
        self._policies = {
            event_type: config["buffer_policy"]
            for event_type, config
            in mapping["events"].items()
        }

        # (agent_id, event_type) -> newest unsent event
        self._latest = {}

        # Reliable events in arrival order.
        self._reliable = deque()
        self._reliable_capacity = reliable_capacity

        # When both kinds are waiting, sends alternate between them so a
        # steady stream of one kind cannot starve the other.
        self._reliable_turn = True

        self._lock = Lock()

    def put(self, event: dict) -> bool:
        """Add an event according to its policy.

        Returns:
            False if the reliable queue is full and the event was refused,
            otherwise True.

        Raises:
            KeyError: The event type is not in the mapping.
            ValueError: The mapping names an unknown policy.
        """

        event_type = event["event_type"]
        policy = self._policies[event_type]

        with self._lock:

            if policy == "latest":

                key = (
                    event["agent_id"],
                    event_type,
                )

                # Overwrites any older unsent value.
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
        """Return the next event to send, without removing it.

        Returns:
            The event, or None if the buffer is empty.
        """

        with self._lock:

            # Reliable goes first on its turn, or whenever there is no
            # latest-value event to send instead.
            if self._reliable and (self._reliable_turn or not self._latest):
                return self._reliable[0]

            if self._latest:
                # Dicts keep insertion order, so this is the oldest key.
                key = next(iter(self._latest))
                return self._latest[key]

            return None

    def acknowledge(self, event: dict) -> None:
        """Remove an event after it has been sent.

        Removal uses identity (``is``), not equality. While an event is
        being sent, the ROS thread may replace it with a newer value of the
        same type; that newer value must survive the acknowledgement.
        """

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

            # After a reliable send it is the other kind's turn, and vice
            # versa.
            self._reliable_turn = (policy != "reliable")

    def discard_latest(self) -> int:
        """Drop all unsent latest-value events; keep reliable ones.

        Called after (re)connecting, because measurements buffered while
        offline no longer describe the robot's current state.

        Returns:
            The number of events dropped.
        """

        with self._lock:
            discarded = len(self._latest)
            self._latest.clear()

            return discarded

    def __len__(self) -> int:
        """Total number of events waiting."""

        with self._lock:
            return len(self._latest) + len(self._reliable)
