"""WebSocket connection from the agent to the ground gateway.

The client runs on its own asyncio event loop, in a network thread separate
from the ROS thread. It owns one job: keep a registered connection to the
gateway alive, send whatever the OutgoingBuffer holds, and receive the
gateway's messages.

Lifecycle of one connection:

    connect -> register -> discard stale measurements -> send + receive
            -> connection ends -> back off -> reconnect

Delivery is at-least-once at best. An event counts as sent once
``websocket.send`` returns, which only means it was handed to the local
network stack, not that the gateway received it. The gateway must therefore
tolerate duplicates (it can deduplicate on ``event_id``).
"""

import asyncio
import json
import logging
from typing import Callable

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed, WebSocketException

from agent.transport.outgoing_buffer import OutgoingBuffer


logger = logging.getLogger(__name__)

# Version of the transport protocol announced at registration.
SCHEMA_VERSION = 1

# How long the gateway has to answer the registration message.
REGISTRATION_TIMEOUT_S = 5.0

# Exponential backoff between reconnection attempts: 1, 2, 4, 8, 10, 10, ...
RECONNECT_INITIAL_DELAY_S = 1.0
RECONNECT_MAX_DELAY_S = 10.0


# Receives each well-formed message from the gateway, on the network thread.
MessageHandler = Callable[[dict], None]


class RegistrationError(Exception):
    """The gateway did not accept the agent's registration"""


class WebSocketClient:
    """Maintains the agent's connection to the gateway.

    Threading model: ``run()`` executes on the network thread's event loop.
    ``notify()`` is the only method that may be called from another thread
    (the ROS thread), after it has put an event in the buffer.
    """

    def __init__(
        self,
        url: str,
        agent_id: str,
        buffer: OutgoingBuffer,
        on_message: MessageHandler | None = None,
    ):
        self._url = url
        self._agent_id = agent_id
        self._buffer = buffer

        # The client only transports messages; what they mean is decided
        # by the owner (diagnostics, in the adapter).
        self._on_message = on_message

        # Set when the buffer may hold something new; the sender sleeps on it.
        self._wakeup = asyncio.Event()

        # The event loop running this client, known once run() starts.
        self._loop = None

    def notify(self) -> None:
        """Wake the sender. Safe to call from any thread.

        asyncio objects are not thread-safe, so the ROS thread must not call
        ``self._wakeup.set()`` directly. ``call_soon_threadsafe`` asks the
        event loop to run ``set()`` on its own thread at the next opportunity.
        """

        # Before run() starts there is no loop to wake. Nothing is lost: the
        # event stays in the buffer and the first send loop will peek it.
        if self._loop is None:
            return

        try:
            self._loop.call_soon_threadsafe(self._wakeup.set)

        # The network thread has stopped and closed its loop (shutdown or
        # crash). The event stays in the buffer; there is no one to wake.
        except RuntimeError:
            pass

    async def run(self) -> None:
        """Connect, and reconnect after every failure, until cancelled."""

        self._loop = asyncio.get_running_loop()
        delay = RECONNECT_INITIAL_DELAY_S

        while True:

            try:
                await self.connect_once()

            # Only failures the network can cause are retried. Anything else
            # (TypeError, AttributeError, ...) is a bug in our code and is
            # left to propagate so it crashes loudly instead of looping.
            except (
                OSError,
                WebSocketException,
                RegistrationError,
                json.JSONDecodeError,
            ) as exc:
                logger.warning("Gateway connection failed: %r", exc)

            else:
                # The connection worked and later ended, so the gateway is
                # reachable: retry quickly rather than at the backed-off delay.
                logger.warning("Gateway connection closed")
                delay = RECONNECT_INITIAL_DELAY_S

            logger.info("Reconnecting in %.0f s", delay)
            await asyncio.sleep(delay)

            delay = min(delay * 2, RECONNECT_MAX_DELAY_S)

    async def connect_once(self) -> None:
        """Run a single connection from opening to closing.

        Returns normally when the connection closes. Raises if connecting
        or registering fails.
        """

        # Leaving the ``async with`` block closes the connection, however
        # the block is left.
        async with connect(self._url) as websocket:

            await self._register(websocket)

            logger.info("Registered with gateway as %s", self._agent_id)

            # Measurements collected while offline are out of date; only
            # fresh values are worth sending. Reliable events are kept.
            discarded = self._buffer.discard_latest()

            if discarded:
                logger.info("Discarded %d stale measurements", discarded)

            # Sending and receiving happen at the same time, as two tasks
            # sharing this event loop.
            sender = asyncio.create_task(self._send_loop(websocket))
            receiver = asyncio.create_task(self._receive_loop(websocket))

            # When either task ends, the connection is finished for both.
            # (A TaskGroup would not do: it waits for *all* tasks, and a
            # receiver that returns on a clean close would leave the sender
            # waiting forever.)
            try:
                done, _ = await asyncio.wait(
                    {sender, receiver},
                    return_when=asyncio.FIRST_COMPLETED,
                )

            # Runs on the normal path and also when connect_once() itself is
            # cancelled (shutdown), so the tasks are never left orphaned.
            # Cancelling an already finished task is a no-op. gather() waits
            # until both have really stopped; return_exceptions=True collects
            # their CancelledErrors instead of raising them here.
            finally:
                sender.cancel()
                receiver.cancel()
                await asyncio.gather(sender, receiver, return_exceptions=True)

            # Both loops turn a closed connection into a normal return, so an
            # exception stored in a finished task can only be a bug.
            # result() re-raises it here so it is not silently swallowed.
            for task in done:
                task.result()

    async def _send_loop(self, websocket) -> None:
        """Send buffered events until the connection closes."""

        while True:

            # Order matters: clear the flag *before* looking at the buffer.
            # If a notify() arrives after the peek, the flag is set again and
            # wait() returns immediately, so no wake-up is lost.
            self._wakeup.clear()
            event = self._buffer.peek()

            if event is None:
                await self._wakeup.wait()
                continue

            # peek() leaves the event in the buffer. If the send fails, it is
            # still there and is sent on the next connection.
            try:
                await websocket.send(json.dumps(event, allow_nan=False))

            except ConnectionClosed:
                return

            # Sent: remove it. acknowledge() only removes this exact object,
            # so a newer value that replaced it meanwhile is kept.
            self._buffer.acknowledge(event)

    async def _receive_loop(self, websocket) -> None:
        """Handle gateway messages until the connection closes.

        Also detects a dead connection while the agent has nothing to send.
        """

        try:
            # Ends quietly on a clean close.
            async for raw in websocket:
                self._handle_message(raw)

        # A broken connection ends this connection, not the client.
        except ConnectionClosed:
            return

    def _handle_message(self, raw) -> None:
        """Process one message from the gateway.

        Malformed messages are logged and dropped; one bad message is not a
        reason to give up a working connection.
        """

        try:
            message = json.loads(raw)

        except json.JSONDecodeError:
            logger.warning("Ignoring non-JSON message from gateway")
            return

        if not isinstance(message, dict):
            logger.warning("Ignoring non-object message from gateway")
            return

        # Application events carry "event_type"; transport messages "type".
        logger.info(
            "Received %s from gateway",
            message.get("event_type", message.get("type")),
        )

        if self._on_message is not None:
            self._on_message(message)

    async def _register(self, websocket) -> None:
        """Identify this agent to the gateway and wait for acceptance.

        Raises:
            RegistrationError: The reply is not a matching "registered".
            TimeoutError: The gateway did not reply in time.
            json.JSONDecodeError: The reply is not JSON.
        """

        await websocket.send(json.dumps({
            "type": "register",
            "agent_id": self._agent_id,
            "schema_version": SCHEMA_VERSION,
        }))

        # Without a timeout, a gateway that accepts the connection but never
        # answers would block this agent forever.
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
