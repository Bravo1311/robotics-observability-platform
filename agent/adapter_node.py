import sys

import rclpy
from rclpy.node import Node
from pathlib import Path
from jsonschema.exceptions import ValidationError

import agent.converters.standard_ros
import agent.converters.px4

from agent.core.config_loader import load_config
from agent.core.subscription_manager import SubscriptionManager
from agent.core.event_builder import EventBuilder
from agent.core.validator import EventValidator


def main():

    config = load_config(sys.argv[1])

    event_builder = EventBuilder(config.agent_id)

    contracts_dir = (
        Path(__file__).resolve().parents[1] / "contracts"
    )

    validator = EventValidator(contracts_dir)

    rclpy.init(args=[])

    node = Node("observability_adapter")

    def on_payload(event_type, payload):
        event = event_builder.build(
            event_type=event_type,
            payload=payload,
        )

        try:
            validator.validate(event)

        except ValidationError as exc:
            node.get_logger().error(
                f"Invalid event: {exec.message}"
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
        rclpy.spin(node)

    except KeyboardInterrupt:
        pass

    finally:
        manager.stop()
        node.destroy_node()

        if rclpy.ok():
            rclpy.shutdown()


if __name__ == "__main__":
    main()