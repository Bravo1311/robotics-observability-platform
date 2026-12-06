"""Entry point of the ROS 2 observability adapter.

Usage (from the repository root, with ROS 2 sourced):

    .venv/bin/python -m agent.adapter_node agent/config/generic_ros.yaml

This module is the composition root: it creates every component and
connects them. Every outgoing event, whatever produced it, passes through
``send()``:

    ROS message  -> converter -+
    heartbeat timer -----------+-> send(): build -> validate -> buffer
    diagnostic request --------+          -> notify -> network thread -> gateway

Threads:
    main (ROS)  runs rclpy.spin: subscription callbacks and the heartbeat.
    network     runs the WebSocketClient; handles diagnostic requests.
"""

import logging
import os
import sys
from pathlib import Path

import rclpy
from jsonschema.exceptions import ValidationError
from rclpy.executors import ExternalShutdownException
from rclpy.node import Node

# Imported for their side effect: each module registers its converters.
import agent.converters.standard_ros  # noqa: F401
import agent.converters.px4  # noqa: F401

from agent.core.config_loader import load_config
from agent.core.event_builder import EventBuilder
from agent.core.subscription_manager import SubscriptionManager
from agent.core.validator import EventValidator
from agent.diagnostics import Diagnostics
from agent.transport.network_thread import NetworkThread
from agent.transport.outgoing_buffer import OutgoingBuffer
from agent.transport.websocket_client import WebSocketClient


logger = logging.getLogger("agent")

CONTRACTS_DIR = Path(__file__).resolve().parents[1] / "contracts"

# contracts/interfaces.md, section 12.
HEARTBEAT_INTERVAL_S = 1.0


def main():
    """Wire the components together, spin until shutdown, clean up."""

    if len(sys.argv) != 2:
        sys.exit("usage: python -m agent.adapter_node <config.yaml>")

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        datefmt="%H:%M:%S",
    )

    # ---------------- components ----------------

    config = load_config(sys.argv[1])

    event_builder = EventBuilder(config.agent_id)
    validator = EventValidator(CONTRACTS_DIR)
    buffer = OutgoingBuffer(CONTRACTS_DIR / "topic_mapping.json")

    diagnostics = Diagnostics(
        output.event_type
        for sub in config.subscriptions if sub.enabled
        for output in sub.outputs if output.enabled
    )

    # ---------------- the single outgoing path ----------------

    def send(event_type, payload, correlation_id=None) -> bool:
        """Build, validate and queue one event, then wake the sender.

        Called from both threads; every step is thread-safe.

        Returns:
            True if the event was queued.
        """

        event = event_builder.build(event_type, payload, correlation_id)

        # An invalid event is a bug in a converter or the contracts: drop it
        # here rather than send something receivers would reject.
        try:
            validator.validate(event)

        except ValidationError as exc:
            logger.error("Invalid %s event: %s", event_type, exc.message)
            return False

        # Only reliable events can be refused (queue full). Contract:
        # overflow must be reported, never silently ignored.
        if not buffer.put(event):
            logger.warning("Outgoing queue full, dropped %s", event_type)
            return False

        client.notify()
        return True

    # ---------------- producers ----------------

    def on_payload(event_type, payload):
        """Converted ROS data. Runs on the ROS thread."""

        if send(event_type, payload):
            diagnostics.record(event_type, payload)

    def emit_heartbeat():
        """Proof of life every second. Runs on the ROS thread (timer)."""

        send("health.heartbeat", {
            "uptime_s": diagnostics.uptime_s(),
            "status": "operational",
        })

    def on_message(message):
        """A message from the gateway. Runs on the network thread."""

        # The gateway refused one of our events (contract violation).
        if message.get("type") == "error":
            logger.error("Gateway rejected event %s: %s",
                         message.get("event_id"), message.get("reason"))
            return

        event_type = message.get("event_type")

        if event_type != "requests.diagnostics":
            logger.warning("Ignoring unexpected message: %s", event_type)
            return

        try:
            validator.validate(message)

        except ValidationError as exc:
            logger.warning("Ignoring invalid diagnostic request: %s",
                           exc.message)
            return

        # Contract section 11: a request is addressed to this agent and
        # starts a new exchange, so its correlation ID is null.
        if (
            message["agent_id"] != config.agent_id
            or message["target"] != config.agent_id
            or message["correlation_id"] is not None
        ):
            logger.warning("Ignoring diagnostic request not meant for %s",
                           config.agent_id)
            return

        diagnostic_type = message["payload"]["diagnostic_type"]
        logger.info("Running %s diagnostic", diagnostic_type)

        # The response's correlation ID links it to the request.
        send(
            "responses.diagnostics",
            diagnostics.run(diagnostic_type),
            correlation_id=message["event_id"],
        )

    # ---------------- network ----------------

    # GATEWAY_URL overrides the config file, e.g. to point at the Pi
    # (contracts/interfaces.md §2: address configurable by environment).
    gateway_url = os.getenv("GATEWAY_URL", config.gateway.url)
    logger.info("Gateway: %s", gateway_url)

    client = WebSocketClient(
        gateway_url,
        config.agent_id,
        buffer,
        on_message=on_message,
    )

    # If the network thread dies of a bug, stop ROS too, so the agent exits
    # with an error instead of silently collecting data it cannot send.
    network = NetworkThread(client, on_crash=rclpy.try_shutdown)

    # ---------------- ROS ----------------

    # args=[] keeps rclpy from interpreting this script's arguments.
    rclpy.init(args=[])

    # One adapter runs per robot, so the node name includes the agent ID
    # (ROS node names may not contain "-").
    node = Node(f"observability_adapter_{config.agent_id.replace('-', '_')}")

    manager = SubscriptionManager(
        node=node,
        config=config,
        on_payload=on_payload,
    )

    # ---------------- run ----------------

    try:
        network.start()
        manager.formalize()
        node.create_timer(HEARTBEAT_INTERVAL_S, emit_heartbeat)

        # Blocks, running callbacks and timers, until shutdown.
        rclpy.spin(node)

    # Ctrl+C, or rclpy shut down by a signal or by on_crash.
    except (KeyboardInterrupt, ExternalShutdownException):
        pass

    # Stop producers first, then the network, then ROS itself.
    finally:
        manager.stop()
        network.stop()
        node.destroy_node()
        rclpy.try_shutdown()

    if network.crashed:
        sys.exit(1)


if __name__ == "__main__":
    main()
