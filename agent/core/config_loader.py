
import math
import re
from dataclasses import dataclass, replace
from pathlib import Path

import yaml

MAX_OUTPUT_RATE_HZ = 10.0


@dataclass(frozen=True)
class OutputConfig:
    event_type: str
    enabled: bool
    converter: str
    max_rate_hz: float
    frame_id: str | None = None


@dataclass(frozen=True)
class SubscriptionConfig:
    name: str
    enabled: bool
    ros_topic: str
    ros_type: str
    qos: str
    outputs: tuple[OutputConfig, ...]


@dataclass(frozen=True)
class GatewayConfig:
    url: str


@dataclass(frozen=True)
class AdapterConfig:
    agent_id: str
    gateway: GatewayConfig
    subscriptions: tuple[SubscriptionConfig, ...]


def load_config(path: str | Path) -> AdapterConfig:

    with Path(path).open(encoding="utf-8") as file:
        raw = yaml.safe_load(file)

    if not isinstance(raw, dict):
        raise ValueError("Invalid adapter configuration")

    agent_id = raw["agent_id"]

    if not isinstance(agent_id, str) or not re.fullmatch(
        r"[a-zA-Z0-9_-]{1,64}", agent_id
    ):
        raise ValueError("Invalid agent ID")

    subscriptions = []

    for sub in raw["subscriptions"]:

        outputs = []

        for output in sub["outputs"]:

            config = OutputConfig(**output)

            if (
                not math.isfinite(config.max_rate_hz)
                or config.max_rate_hz <= 0
            ):
                raise ValueError(
                    f"Invalid rate for {config.event_type}"
                )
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
