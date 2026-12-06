"""Ground gateway: the only bridge between robotic agents and Redpanda.

Agents never talk to the broker. They hold one WebSocket connection each
to this gateway, which:

1. registers the agent (transport handshake, contracts/interfaces.md §5);
2. validates every event the agent sends (§3) and checks that it really
   comes from the registered agent (§4);
3. publishes valid events to the topic named in topic_mapping.json, keyed
   by agent_id, with the reception time in a ``received_at`` header (§6);
4. consumes diagnostic requests from ``agents.requests`` and forwards each
   to the target agent's connection, unless it has expired (§10, §11).

Threads: the asyncio loop runs the WebSocket server and the producer's
delivery polling; a separate thread runs the blocking Kafka consumer for
requests and hands each request to the loop.
"""

import asyncio
import json
import logging
import os
import re
import signal
import threading
from datetime import datetime, timedelta, timezone
from http import HTTPStatus
from pathlib import Path

from confluent_kafka import Consumer, KafkaError, Producer
from jsonschema.exceptions import ValidationError
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from validator import EventValidator


logger = logging.getLogger("gateway")

BROKERS = os.getenv("KAFKA_BROKERS", "redpanda:9092")
HOST = os.getenv("GATEWAY_HOST", "0.0.0.0")
PORT = int(os.getenv("GATEWAY_PORT", "8765"))
CONTRACTS_DIR = Path(os.getenv("CONTRACTS_DIR", "/contracts"))

AGENT_PATH = "/ws/agent"
HEALTH_PATH = "/health"
SCHEMA_VERSION = 1
REGISTRATION_TIMEOUT_S = 5.0

# Same rule as the envelope schema.
AGENT_ID_PATTERN = re.compile(r"[a-zA-Z0-9_-]{1,64}")

REQUESTS_TOPIC = "agents.requests"
OUTBOUND_GROUP = "gateway-outbound"


def utc_now() -> str:
    """Current UTC time in the contract's canonical format."""

    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def parse_timestamp(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


class Gateway:

    def __init__(self):

        self._validator = EventValidator(CONTRACTS_DIR)

        with (CONTRACTS_DIR / "topic_mapping.json").open() as file:
            self._mapping = json.load(file)["events"]

        # agent_id -> the connection currently registered for it.
        # Only touched on the event loop thread, so no lock is needed.
        self._agents = {}

        self._producer = Producer({
            "bootstrap.servers": BROKERS,
            # Wait for the broker to store the record; no duplicates from
            # the producer's own internal retries.
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
        })

        self._loop = None
        self._stopping = threading.Event()

    # --------------------------------------------------
    # Lifecycle
    # --------------------------------------------------

    async def run(self) -> None:

        self._loop = asyncio.get_running_loop()

        stop = self._loop.create_future()
        for sig in (signal.SIGINT, signal.SIGTERM):
            self._loop.add_signal_handler(sig, stop.set_result, None)

        consumer_thread = threading.Thread(
            target=self._consume_requests, name="requests", daemon=True
        )
        consumer_thread.start()
        poller = asyncio.create_task(self._poll_deliveries())

        async with serve(
            self._handle_connection,
            HOST,
            PORT,
            process_request=self._process_request,
        ):
            logger.info("Listening on ws://%s:%d%s", HOST, PORT, AGENT_PATH)
            await stop

        logger.info("Shutting down")
        self._stopping.set()
        poller.cancel()
        consumer_thread.join(timeout=5)

        remaining = self._producer.flush(5)
        if remaining:
            logger.error("%d events were not published before exit",
                         remaining)

    def _process_request(self, connection, request):
        """Answer health checks over plain HTTP; reject unknown paths."""

        if request.path == HEALTH_PATH:
            return connection.respond(HTTPStatus.OK, "ok\n")

        if request.path != AGENT_PATH:
            return connection.respond(HTTPStatus.NOT_FOUND, "not found\n")

        return None

    # --------------------------------------------------
    # Agent connections
    # --------------------------------------------------

    async def _handle_connection(self, websocket) -> None:

        agent_id = await self._register(websocket)
        if agent_id is None:
            return

        try:
            async for raw in websocket:
                await self._handle_event(websocket, agent_id, raw)

        except ConnectionClosed:
            pass

        finally:
            # A replacement connection may already own this agent_id; only
            # remove the registry entry if it is still ours (§5).
            if self._agents.get(agent_id) is websocket:
                del self._agents[agent_id]
                logger.info("Agent %s disconnected", agent_id)

    async def _register(self, websocket) -> str | None:
        """Run the registration handshake; return the agent ID or None."""

        try:
            raw = await asyncio.wait_for(
                websocket.recv(), timeout=REGISTRATION_TIMEOUT_S
            )
            message = json.loads(raw)

        except (TimeoutError, ConnectionClosed, json.JSONDecodeError):
            await websocket.close(1008, "registration required")
            return None

        if not isinstance(message, dict):
            message = {}

        agent_id = message.get("agent_id")

        if (
            message.get("type") != "register"
            or not isinstance(agent_id, str)
            or not AGENT_ID_PATTERN.fullmatch(agent_id)
            or message.get("schema_version") != SCHEMA_VERSION
        ):
            await self._send_error(websocket, None, "invalid registration")
            await websocket.close(1008, "invalid registration")
            return None

        previous = self._agents.get(agent_id)
        self._agents[agent_id] = websocket

        # Only one authoritative connection per agent: the newest wins.
        if previous is not None:
            logger.warning("Agent %s reconnected; closing old connection",
                           agent_id)
            await previous.close(1000, "superseded")

        await websocket.send(json.dumps({
            "type": "registered",
            "agent_id": agent_id,
        }))

        logger.info("Agent %s registered from %s",
                    agent_id, websocket.remote_address[0])
        return agent_id

    async def _handle_event(self, websocket, agent_id, raw) -> None:
        """Validate one event and publish it, or reject it explicitly."""

        received_at = utc_now()
        event = None

        try:
            event = json.loads(raw)
            if not isinstance(event, dict):
                raise ValidationError("Event must be a JSON object")

            self._validator.validate(event)
            config = self._mapping[event["event_type"]]

            if config["direction"] != "agent_to_ground":
                raise ValidationError(
                    f"{event['event_type']} may not be sent by agents"
                )

            if (
                event["agent_id"] != agent_id
                or event["source"] != agent_id
                or event["target"] != "ground"
            ):
                raise ValidationError(
                    f"Identity does not match registered agent {agent_id}"
                )

        except (json.JSONDecodeError, ValidationError) as exc:
            reason = getattr(exc, "message", str(exc))
            event_id = (
                event.get("event_id") if isinstance(event, dict) else None
            )
            logger.warning("Rejected event from %s: %s", agent_id, reason)
            await self._send_error(websocket, event_id, reason)
            return

        self._publish(config["topic"], agent_id, raw, received_at)

    async def _send_error(self, websocket, event_id, reason) -> None:

        try:
            await websocket.send(json.dumps({
                "type": "error",
                "event_id": event_id,
                "reason": reason[:1024],
            }))

        except ConnectionClosed:
            pass

    # --------------------------------------------------
    # Publishing to Redpanda
    # --------------------------------------------------

    def _publish(self, topic, agent_id, raw, received_at) -> None:

        value = raw.encode("utf-8") if isinstance(raw, str) else raw

        try:
            self._producer.produce(
                topic,
                key=agent_id.encode("utf-8"),
                value=value,
                headers=[("received_at", received_at.encode("utf-8"))],
                on_delivery=self._on_delivery,
            )

        # The producer's local queue is full: the broker is unreachable or
        # too slow. Report it; never block the event loop waiting.
        except BufferError:
            logger.error("Producer queue full; dropped event from %s",
                         agent_id)

    @staticmethod
    def _on_delivery(error, message) -> None:

        if error is not None:
            logger.error("Publication to %s failed: %s",
                         message.topic(), error)

    async def _poll_deliveries(self) -> None:
        """Let the producer run delivery callbacks without blocking."""

        while True:
            self._producer.poll(0)
            await asyncio.sleep(0.05)

    # --------------------------------------------------
    # Diagnostic requests: Redpanda -> agent
    # --------------------------------------------------

    def _consume_requests(self) -> None:
        """Runs in its own thread (Consumer.poll blocks)."""

        consumer = Consumer({
            "bootstrap.servers": BROKERS,
            "group.id": OUTBOUND_GROUP,
            # Requests are only useful while fresh; never replay old ones.
            "auto.offset.reset": "latest",
        })
        consumer.subscribe([REQUESTS_TOPIC])

        try:
            while not self._stopping.is_set():
                message = consumer.poll(0.5)

                if message is None:
                    continue

                if message.error():
                    if message.error().code() != KafkaError._PARTITION_EOF:
                        logger.error("Request consumer: %s", message.error())
                    continue

                self._loop.call_soon_threadsafe(
                    self._dispatch_request, message.value()
                )

        finally:
            consumer.close()

    def _dispatch_request(self, raw: bytes) -> None:
        """Runs on the event loop: check the request, forward it."""

        try:
            request = json.loads(raw)
            self._validator.validate(request)

            if request["event_type"] != "requests.diagnostics":
                raise ValidationError("Not a diagnostic request")

        except (json.JSONDecodeError, ValidationError) as exc:
            logger.warning("Dropped invalid request: %s",
                           getattr(exc, "message", exc))
            return

        target = request["target"]
        expires = (
            parse_timestamp(request["timestamp"])
            + timedelta(milliseconds=request["payload"]["timeout_ms"])
        )

        if datetime.now(timezone.utc) > expires:
            logger.warning("Dropped expired request %s for %s",
                           request["event_id"], target)
            return

        websocket = self._agents.get(target)

        if websocket is None:
            logger.warning("Agent %s unavailable for request %s",
                           target, request["event_id"])
            return

        asyncio.ensure_future(self._forward(websocket, target, raw))

    async def _forward(self, websocket, target, raw: bytes) -> None:

        try:
            await websocket.send(raw.decode("utf-8"))
            logger.info("Forwarded diagnostic request to %s", target)

        except ConnectionClosed:
            logger.warning("Agent %s disconnected before request delivery",
                           target)


def main() -> None:

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )

    # websockets logs every HTTP request (each Docker health check) at INFO.
    logging.getLogger("websockets.server").setLevel(logging.WARNING)

    asyncio.run(Gateway().run())


if __name__ == "__main__":
    main()
