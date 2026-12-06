"""Loads and checks the adapter's YAML configuration.

The configuration says which ROS topics to subscribe to and which events to
produce from each one. It is parsed into frozen dataclasses so the rest of
the agent works with typed, immutable values instead of raw dictionaries.
"""

import math
import re
from dataclasses import dataclass, replace
from pathlib import Path

import yaml

# Upper bound for any output's rate, whatever the configuration asks for,
# to protect the Wi-Fi link and the broker.
MAX_OUTPUT_RATE_HZ = 10.0


@dataclass(frozen=True)
class OutputConfig:
    """One event type produced from a subscription."""

    event_type: str
    enabled: bool
    # Name of a registered converter, see agent/converters/registry.py.
    converter: str
    max_rate_hz: float
    frame_id: str | None = None


@dataclass(frozen=True)
class SubscriptionConfig:
    """One ROS topic and the outputs derived from it."""

    name: str
    enabled: bool
    ros_topic: str
    # Full ROS type name, e.g. "nav_msgs/msg/Odometry".
    ros_type: str
    # Key into subscription_manager.QOS_PROFILES.
    qos: str
    outputs: tuple[OutputConfig, ...]


@dataclass(frozen=True)
class GatewayConfig:
    """Where the agent connects, e.g. "ws://192.168.1.50:8765/ws/agent"."""

    url: str


@dataclass(frozen=True)
class AdapterConfig:
    """Complete configuration of one agent."""

    agent_id: str
    gateway: GatewayConfig
    subscriptions: tuple[SubscriptionConfig, ...]


def load_config(path: str | Path) -> AdapterConfig:
    """Parse and check the YAML file at ``path``.

    Raises:
        ValueError: The configuration is invalid.
        KeyError: A required key is missing.
    """

    with Path(path).open(encoding="utf-8") as file:
        # safe_load never constructs arbitrary Python objects from YAML tags.
        raw = yaml.safe_load(file)

    if not isinstance(raw, dict):
        raise ValueError("Invalid adapter configuration")

    agent_id = raw["agent_id"]

    # Same pattern as the contracts. The ID is also the broker message key.
    if not isinstance(agent_id, str) or not re.fullmatch(
        r"[a-zA-Z0-9_-]{1,64}", agent_id
    ):
        raise ValueError("Invalid agent ID")

    subscriptions = []

    for sub in raw["subscriptions"]:

        outputs = []

        for output in sub["outputs"]:

            # Unknown or missing keys raise TypeError here.
            config = OutputConfig(**output)

            if (
                not math.isfinite(config.max_rate_hz)
                or config.max_rate_hz <= 0
            ):
                raise ValueError(
                    f"Invalid rate for {config.event_type}"
                )

            # The dataclass is frozen, so build a copy with the capped rate.
            config = replace(
                config,
                max_rate_hz=min(
                    config.max_rate_hz,
                    MAX_OUTPUT_RATE_HZ
                )
            )

            outputs.append(config)

        subscription = SubscriptionConfig(
            name=sub["name"],
            enabled=sub["enabled"],
            ros_topic=sub["ros_topic"],
            ros_type=sub["ros_type"],
            qos=sub["qos"],
            outputs=tuple(outputs),
        )

        subscriptions.append(subscription)

    return AdapterConfig(
        agent_id=agent_id,
        gateway=GatewayConfig(**raw["gateway"]),
        subscriptions=tuple(subscriptions),
    )
