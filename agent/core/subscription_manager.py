"""Creates the ROS subscriptions described by the configuration.

For every incoming ROS message, each enabled output of that subscription is
rate-limited, converted to a contract payload, and handed to a callback.
This module knows nothing about envelopes, validation or the network.
"""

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


# Called with (event_type, payload) for every converted message.
PayloadHandler = Callable[[str, dict], None]


# Configurable QoS profiles. "sensor_data" is best-effort with a small
# queue, which matches how flight controllers and simulators publish
# high-rate telemetry; a reliable subscriber would not receive it.
QOS_PROFILES = {
    "sensor_data": qos_profile_sensor_data,
    "default": QoSProfile(depth=10),
}


class SubscriptionManager:
    """Owns the adapter's ROS subscriptions."""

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
        """Subscribe to every enabled topic that has an enabled output."""

        for sub in self._config.subscriptions:

            if not sub.enabled:
                continue

            # Subscribing without any output would only cost bandwidth.
            if not any(o.enabled for o in sub.outputs):
                continue

            self._create_subscription(sub)

    def _create_subscription(
        self,
        config: SubscriptionConfig,
    ):
        """Create one subscription and its per-output processing chain."""

        # Resolve the message class at runtime from its name, so new
        # message types need configuration only, not code.
        message_type = get_message(config.ros_type)

        if config.qos not in QOS_PROFILES:
            raise ValueError(f"Unknown QoS: {config.qos}")

        qos = QOS_PROFILES[config.qos]

        # Looked up once here, not on every message. Each output has its
        # own rate limiter, so outputs of one topic are limited separately.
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

                    # None means the converter judged the message unusable
                    # (invalid estimate, NaN, ...). Skip it silently.
                    if payload is None:
                        continue

                    self._on_payload(
                        output.event_type,
                        payload,
                    )

                # Deliberately broad: one faulty converter or message must
                # not stop the other outputs or kill the ROS callback.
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

        # Keep a reference; a subscription that is garbage-collected stops.
        self._subscriptions.append(subscription)

        self._node.get_logger().info(
            f"Subscribed to {config.ros_topic}"
        )

    def stop(self):
        """Destroy all subscriptions created by this manager."""

        for subscription in self._subscriptions:
            self._node.destroy_subscription(subscription)

        self._subscriptions.clear()
