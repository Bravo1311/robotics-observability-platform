
from typing import Callable

from rclpy.node import Node
from rclpy.qos import QoSProfile, qos_profile_sensor_data
from rosidl_runtime_py.utilities import get_message

from agent.core.config_loader import (
    AdapterConfig,
    SubscriptionConfig,
)
from agent.converters.registry import get_converter
from agent.core.rate_limiter import RateLimiter


PayloadHandler = Callable[[str, dict], None]


QOS_PROFILES = {
    "sensor_data": qos_profile_sensor_data,
    "default": QoSProfile(depth=10),
}


class SubscriptionManager:

    def __init__(
        self,
        node: Node,
        config: AdapterConfig,
        on_payload: PayloadHandler,
    ):
        self._node = node
        self._config = config
        self._on_payload = on_payload

        self._subscriptions = []

    def formalize(self):

        for sub in self._config.subscriptions:

            if not sub.enabled:
                continue

            if not any(o.enabled for o in sub.outputs):
                continue

            self._create_subscription(sub)

    def _create_subscription(
        self,
        config: SubscriptionConfig,
    ):

        message_type = get_message(config.ros_type)

        if config.qos not in QOS_PROFILES:
            raise ValueError(f"Unknown QoS: {config.qos}")

        qos = QOS_PROFILES[config.qos]

        converters = [
            (
                output,
                get_converter(output.converter),
                RateLimiter(output.max_rate_hz),
            )
            for output in config.outputs
            if output.enabled
        ]

        def callback(msg):

            for output, converter, limiter in converters:

                try:
                    if not limiter.allow():
                        continue

                    payload = converter(msg, output)

                    if payload is None:
                        continue

                    self._on_payload(
                        output.event_type,
                        payload,
                    )

                except Exception as exc:
                    self._node.get_logger().error(
                        f"{output.converter}: {exc}"
                    )

        subscription = self._node.create_subscription(
            message_type,
            config.ros_topic,
            callback,
            qos,
        )

        self._subscriptions.append(subscription)

        self._node.get_logger().info(
            f"Subscribed to {config.ros_topic}"
        )

    def stop(self):

        for subscription in self._subscriptions:
            self._node.destroy_subscription(subscription)

        self._subscriptions.clear()
