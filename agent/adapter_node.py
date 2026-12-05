"""Entry point of the ROS 2 observability adapter.

Usage (from the repository root, with ROS 2 sourced):

    .venv/bin/python -m agent.adapter_node agent/config/generic_ros.yaml

Pipeline for each ROS message:

    ROS topic -> converter -> EventBuilder -> EventValidator -> output

The output is currently printed; it will be the OutgoingBuffer and the
WebSocketClient running in a network thread.
"""

import sys

import rclpy
from rclpy.node import Node
from pathlib import Path
from jsonschema.exceptions import ValidationError

# Imported for their side effect: each module registers its converters.
import agent.converters.standard_ros  # noqa: F401
import agent.converters.px4  # noqa: F401

from agent.core.config_loader import load_config
from agent.core.subscription_manager import SubscriptionManager
from agent.core.event_builder import EventBuilder
from agent.core.validator import EventValidator


def main():
    """Load the configuration, subscribe to ROS topics and spin."""

    config = load_config(sys.argv[1])

    event_builder = EventBuilder(config.agent_id)

    contracts_dir = (
        Path(__file__).resolve().parents[1] / "contracts"
    )

    validator = EventValidator(contracts_dir)

    # args=[] keeps rclpy from interpreting this script's arguments.
    rclpy.init(args=[])

    node = Node("observability_adapter")

    def on_payload(event_type, payload):
        """Turn a converted payload into a validated event and output it.

        Runs on the ROS thread, inside the subscription callback.
        """

        event = event_builder.build(
            event_type=event_type,
            payload=payload,
        )

        # An invalid event is a bug in a converter or the contracts: log it
        # and drop the event rather than send something receivers reject.
        try:
            validator.validate(event)

        except ValidationError as exc:
            node.get_logger().error(
                f"Invalid event: {exc.message}"
            )
            return

        print(event)

    manager = SubscriptionManager(
        node=node,
        config=config,
        on_payload=on_payload,
    )

    try:
        manager.formalize()
        # Blocks, running subscription callbacks, until shutdown.
        rclpy.spin(node)

    # Ctrl+C is the normal way to stop the adapter.
    except KeyboardInterrupt:
        pass

    finally:
        manager.stop()
        node.destroy_node()

        # rclpy may already have shut down after a signal.
        if rclpy.ok():
            rclpy.shutdown()


if __name__ == "__main__":
    main()
