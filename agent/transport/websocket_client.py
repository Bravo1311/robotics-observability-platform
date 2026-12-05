import asyncio
import json
import logging


from websockets.asyncio.client import connect
from websockets.exceptions import WebSocketException


logger = logging.getLogger(__name__)

SCHEMA_VERSION = 1
REGISTRATION_TIMEOUT_S = 5.0

RECONNECT_INITIAL_DELAY_S = 1.0
RECONNECT_MAX_DELAY_S = 10.0


class RegistrationError(Exception):
    """The gateway did not accept the agent's registration"""


class WebSocketClient:

    def __init__(self, url: str, agent_id: str):
        self._url = url
        self._agent_id = agent_id

    async def run(self) -> None:

        delay = RECONNECT_INITIAL_DELAY_S

        while True:

            try:
                await self.connect_once()

            except(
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
            await websocket.wait_closed()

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
