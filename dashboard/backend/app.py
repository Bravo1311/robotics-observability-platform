"""Dashboard backend: fleet state for browsers (contracts/interfaces.md §2, §13).

* Consumes agent events from Redpanda (consumer group ``fleet-live``) and
  keeps the latest state per agent in memory; no database.
* ``GET  /api/agents``                      snapshot of the whole fleet
* ``WS   /ws/live``                         snapshot, then live updates
* ``POST /api/agents/{id}/diagnostics``     publish a read-only diagnostic
                                            request to ``agents.requests``

Threads: a background thread runs the blocking Kafka consumer; it hands
every event to the asyncio loop, which owns the state and the browsers.
"""

import asyncio
import json
import logging
import os
import threading
import time
import uuid
from collections import deque
from contextlib import asynccontextmanager
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, Producer
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel


logger = logging.getLogger("dashboard")

BROKERS = os.getenv("KAFKA_BROKERS", "redpanda:9092")
GROUP_ID = os.getenv("CONSUMER_GROUP", "fleet-live")

TOPICS = ["agents.telemetry", "agents.health", "agents.events",
          "agents.responses"]
REQUESTS_TOPIC = "agents.requests"

# contracts/interfaces.md §12: offline after 3 s without a heartbeat.
HEARTBEAT_TIMEOUT_S = 3.0

MAX_STATUS_EVENTS = 50
MAX_DIAGNOSTICS = 20
SEEN_IDS = 10_000
CLIENT_QUEUE = 500


def utc_now() -> str:
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def parse_ts(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


# --------------------------------------------------
# Fleet state (only touched on the event loop)
# --------------------------------------------------

class FleetState:

    def __init__(self):
        self.agents = {}

        # Duplicate events must not cause duplicate updates (§13).
        self._seen = set()
        self._seen_order = deque()

    def _agent(self, agent_id):
        return self.agents.setdefault(agent_id, {
            "agent_id": agent_id,
            "last_heartbeat_mono": None,
            "streams": {},                                 # event_type -> latest
            "status_events": deque(maxlen=MAX_STATUS_EVENTS),
            "diagnostics": deque(maxlen=MAX_DIAGNOSTICS),
        })

    def apply(self, event, received_at) -> bool:
        """Apply one event; return False if it changed nothing."""

        event_id = event["event_id"]
        if event_id in self._seen:
            return False

        self._seen.add(event_id)
        self._seen_order.append(event_id)
        if len(self._seen_order) > SEEN_IDS:
            self._seen.discard(self._seen_order.popleft())

        agent = self._agent(event["agent_id"])
        event_type = event["event_type"]
        entry = {
            "event_id": event_id,
            "timestamp": event["timestamp"],
            "received_at": received_at,
            "payload": event["payload"],
        }

        if event_type == "health.heartbeat":
            agent["last_heartbeat_mono"] = time.monotonic()

        if event_type == "events.status":
            agent["status_events"].append(entry)
            return True

        if event_type == "responses.diagnostics":
            agent["diagnostics"].append(
                {**entry, "correlation_id": event["correlation_id"]}
            )
            return True

        # Latest-value streams: an older observation never overwrites a
        # newer one, compared by the original event timestamp (§13).
        current = agent["streams"].get(event_type)
        if current is not None and (
            parse_ts(current["timestamp"]) >= parse_ts(event["timestamp"])
        ):
            return False

        agent["streams"][event_type] = entry
        return True

    def agent_view(self, agent_id):
        agent = self.agents[agent_id]
        last = agent["last_heartbeat_mono"]
        age = None if last is None else round(time.monotonic() - last, 3)

        return {
            "agent_id": agent_id,
            # Offline agents stay visible with their last state (§12).
            "online": age is not None and age <= HEARTBEAT_TIMEOUT_S,
            "heartbeat_age_s": age,
            "streams": agent["streams"],
            "status_events": list(agent["status_events"]),
            "diagnostics": list(agent["diagnostics"]),
        }

    def snapshot(self):
        return {
            agent_id: self.agent_view(agent_id)
            for agent_id in sorted(self.agents)
        }


# --------------------------------------------------
# Application
# --------------------------------------------------

state = FleetState()
clients: set[asyncio.Queue] = set()
stopping = threading.Event()
producer = None


def broadcast(message: dict) -> None:
    """Queue a message for every browser; drop browsers that fall behind."""

    for queue in list(clients):
        try:
            queue.put_nowait(message)
        except asyncio.QueueFull:
            # The browser's loop sees it is no longer registered and ends.
            clients.discard(queue)


def handle_record(raw: bytes, received_at: str | None) -> None:
    """Runs on the event loop for every consumed record."""

    try:
        event = json.loads(raw)
        event["agent_id"], event["event_type"], event["event_id"]
    except (ValueError, TypeError, KeyError):
        logger.warning("Skipping malformed record")
        return

    if state.apply(event, received_at):
        broadcast({"type": "event", "event": event,
                   "received_at": received_at})


def consume(loop: asyncio.AbstractEventLoop) -> None:
    """Background thread: Redpanda -> event loop."""

    consumer = Consumer({
        "bootstrap.servers": BROKERS,
        "group.id": GROUP_ID,
        "auto.offset.reset": "latest",
    })
    consumer.subscribe(TOPICS)

    try:
        while not stopping.is_set():
            message = consumer.poll(0.5)
            if message is None:
                continue
            if message.error():
                if message.error().code() != KafkaError._PARTITION_EOF:
                    logger.error("Consumer: %s", message.error())
                continue

            headers = dict(message.headers() or [])
            received = headers.get("received_at")
            received = received.decode() if received else None

            loop.call_soon_threadsafe(handle_record, message.value(), received)
    finally:
        consumer.close()


async def connectivity_ticker() -> None:
    """Once a second, tell browsers which agents are online."""

    while True:
        await asyncio.sleep(1.0)
        if clients:
            broadcast({
                "type": "connectivity",
                "agents": {
                    agent_id: {
                        "online": view["online"],
                        "heartbeat_age_s": view["heartbeat_age_s"],
                    }
                    for agent_id, view in state.snapshot().items()
                },
            })


async def poll_producer() -> None:
    while True:
        producer.poll(0)
        await asyncio.sleep(0.1)


@asynccontextmanager
async def lifespan(app):
    global producer

    producer = Producer({"bootstrap.servers": BROKERS, "acks": "all"})
    loop = asyncio.get_running_loop()
    thread = threading.Thread(target=consume, args=(loop,), daemon=True)
    thread.start()
    tasks = [asyncio.create_task(connectivity_ticker()),
             asyncio.create_task(poll_producer())]

    yield

    stopping.set()
    for task in tasks:
        task.cancel()
    thread.join(timeout=5)
    producer.flush(5)


app = FastAPI(title="Fleet dashboard backend", lifespan=lifespan)

# Mission Control is served from another origin on the LAN.
app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["GET", "POST"],
    allow_headers=["*"],
)


STATIC_DIR = Path(__file__).parent / "static"


@app.get("/", include_in_schema=False)
def index():
    """Minimal built-in fleet page (Mission Control can use the API too)."""
    return FileResponse(STATIC_DIR / "index.html")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/api/agents")
def get_agents():
    return state.snapshot()


class DiagnosticRequest(BaseModel):
    diagnostic_type: str
    timeout_ms: int = 5000


@app.post("/api/agents/{agent_id}/diagnostics", status_code=202)
def request_diagnostics(agent_id: str, body: DiagnosticRequest):
    """Publish a read-only diagnostic request for one agent."""

    if body.diagnostic_type not in ("system", "battery", "sensors",
                                    "software"):
        raise HTTPException(422, "Unsupported diagnostic type")
    if not 100 <= body.timeout_ms <= 30000:
        raise HTTPException(422, "timeout_ms must be 100..30000")
    if agent_id not in state.agents:
        raise HTTPException(404, "Unknown agent")

    event = {
        "event_id": str(uuid.uuid4()),
        "schema_version": 1,
        "agent_id": agent_id,
        "event_type": "requests.diagnostics",
        "timestamp": utc_now(),
        "source": "ground",
        "target": agent_id,
        "correlation_id": None,
        "payload": {
            "diagnostic_type": body.diagnostic_type,
            "timeout_ms": body.timeout_ms,
        },
    }

    producer.produce(
        REQUESTS_TOPIC,
        key=agent_id.encode(),
        value=json.dumps(event).encode(),
    )

    return {"request_id": event["event_id"]}


@app.websocket("/ws/live")
async def live(websocket: WebSocket):
    """Send a snapshot, then every update, to one browser."""

    await websocket.accept()
    queue = asyncio.Queue(maxsize=CLIENT_QUEUE)

    # Snapshot and registration happen without an await in between, so no
    # update can fall between them.
    snapshot = {"type": "snapshot", "agents": state.snapshot()}
    clients.add(queue)

    try:
        await websocket.send_text(json.dumps(snapshot, default=list))
        while queue in clients:
            message = await queue.get()
            await websocket.send_text(json.dumps(message, default=list))
    # Disconnected browsers surface as either, depending on timing.
    except (WebSocketDisconnect, RuntimeError):
        pass
    finally:
        clients.discard(queue)
