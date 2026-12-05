import asyncio
import json
import logging

from websockets.asyncio.client import connect


logger = logging.getLogger(__name__)

SCHEMA_VERSION = 1
REGISTRATION_TIMEOUT_S = 5.0


class RegistrationError(Exception):
    """The gateway did not accept the agent's registration"""


class WebSocketClient:

    def __init__(self, url: str, agent_id: str):
        self._url = url
        self._agent_id = agent_id

    async def connect_once(self) -> None:

        async with connect(self._url) as websocket:

            await self._register(websocket)

            logger.info("Registered with gateway as %s", self._agent_id)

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
