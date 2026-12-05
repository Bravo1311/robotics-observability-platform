"""Wraps converter payloads in the common event envelope.

The envelope's fields are defined by ``contracts/envelope.schema.json``.
"""

import uuid
from datetime import datetime, timezone


class EventBuilder:
    """Creates envelopes for one agent."""

    def __init__(self, agent_id: str):
        self._agent_id = agent_id

    def build(
        self,
        event_type: str,
        payload: dict,
        correlation_id: str | None = None,
    ) -> dict:
        """Return a complete event for the given payload.

        Args:
            event_type: Event type, e.g. ``"health.battery"``.
            payload: Contract-shaped payload from a converter.
            correlation_id: ``event_id`` of the request this event answers
                (diagnostics responses); None for ordinary events.
        """

        return {
            # Unique per event, so receivers can detect duplicates.
            "event_id": str(uuid.uuid4()),
            "schema_version": 1,
            "agent_id": self._agent_id,
            "event_type": event_type,
            # UTC, RFC 3339 with millisecond precision and a "Z" suffix,
            # e.g. "2026-12-06T10:15:30.123Z".
            "timestamp": datetime.now(timezone.utc)
                .isoformat(timespec="milliseconds")
                .replace("+00:00", "Z"),
            "source": self._agent_id,
            "target": "ground",
            "correlation_id": correlation_id,
            "payload": payload,
        }
