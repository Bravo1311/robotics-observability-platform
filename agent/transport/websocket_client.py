import asyncio
import json
import logging

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, WebSocketException

from agent.transport.outgoing_buffer import OutgoingBuffer


logger = logging.getLogger(__name__)

SCHEMA_VERSION = 1
REGISTRATION_TIMEOUT_S = 5.0

RECONNECT_INITIAL_DELAY_S = 1.0
RECONNECT_MAX_DELAY_S = 10.0


class RegistrationError(Exception):
    """The gateway did not accept the agent's registration"""


class WebSocketClient:

    def __init__(self, url: str, agent_id: str, buffer: OutgoingBuffer):
        self._url = url
        self._agent_id = agent_id
        self._buffer = buffer

        self._wakeup = asyncio.Event()
        self._loop = None

    def notify(self) -> None:

        if self._loop is not None:
            self._loop.call_soon_threadsafe(self._wakeup.set)

    async def run(self) -> None:

        self._loop = asyncio.get_running_loop()
        delay = RECONNECT_INITIAL_DELAY_S

        while True:

            try:
                await self.connect_once()

            except (
                OSError,
                WebSocketException,
                RegistrationError,
                json.JSONDecodeError,
            ) as exc:
                logger.warning("Gateway connection failed: %r", exc)

            else:
                logger.warning("Gateway connection closed")
                delay = RECONNECT_INITIAL_DELAY_S

            logger.info("Reconnecting in %.0f s", delay)
            await asyncio.sleep(delay)

            delay = min(delay * 2, RECONNECT_MAX_DELAY_S)

    async def connect_once(self) -> None:

        async with connect(self._url) as websocket:

            await self._register(websocket)

            logger.info("Registered with gateway as %s", self._agent_id)
            discarded = self._buffer.discard_latest()

            if discarded:
                logger.info("Discarded %d stale measurements", discarded)

            sender = asyncio.create_task(self._send_loop(websocket))
            receiver = asyncio.create_task(self._receive_loop(websocket))

            try:
                done, _ = await asyncio.wait(
                    {sender, receiver},
                    return_when=asyncio.FIRST_COMPLETED,
                )

            finally:
                sender.cancel()
                receiver.cancel()
                await asyncio.gather(sender, receiver, return_exceptions=True)

            for task in done:
                task.result()

    async def _send_loop(self, websocket) -> None:

        while True:

            self._wakeup.clear()
            event = self._buffer.peek()

            if event is None:
                await self._wakeup.wait()
                continue

            try:
                await websocket.send(json.dumps(event, allow_nan=False))

            except ConnectionClosed:
                return

            self._buffer.acknowledge(event)

    async def _receive_loop(self, websocket) -> None:

        try:
            async for raw in websocket:
                self._handle_message(raw)

        except ConnectionClosed:
            return

    def _handle_message(self, raw) -> None:

        try:
            message = json.loads(raw)

        except json.JSONDecodeError:
            logger.warning("Ignoring non-JSON message from gateway")
            return

        if not isinstance(message, dict):
            logger.warning("Ignoring non-object message from gateway")
            return

        logger.info(
            "Received %s from gateway",
            message.get("event_type", message.get("type")),
        )

    async def _register(self, websocket) -> None:

        await websocket.send(json.dumps({
            "type": "register",
            "agent_id": self._agent_id,
            "schema_version": SCHEMA_VERSION,
        }))

        raw = await asyncio.wait_for(
            websocket.recv(),
            timeout=REGISTRATION_TIMEOUT_S,
        )

        reply = json.loads(raw)

        if (
            not isinstance(reply, dict)
            or reply.get("type") != "registered"
            or reply.get("agent_id") != self._agent_id
        ):
            raise RegistrationError(f"Unexpected reply: {reply}")
