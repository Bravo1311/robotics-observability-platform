import uuid
from datetime import datetime, timezone


class EventBuilder:

    def __init__(self, agent_id: str):
        self._agent_id = agent_id

    def build(
        self,
        event_type: str,
        payload: dict,
        correlation_id: str | None = None,
    ) -> dict:

        return {
            "event_id": str(uuid.uuid4()),
            "schema_version": 1,
            "agent_id": self._agent_id,
            "event_type": event_type,
            "timestamp": datetime.now(timezone.utc)
                .isoformat(timespec="milliseconds")
                .replace("+00:00", "Z"),
            "source": self._agent_id,
            "target": "ground",
            "correlation_id": correlation_id,
            "payload": payload,
        }