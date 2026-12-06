"""Registry that maps converter names (used in the YAML configuration) to
converter functions.

A converter turns one ROS message into a contract payload:

    converter(msg, output_config) -> dict | None

It returns None when the message holds no usable data (an invalid estimate,
NaN values, ...). Converters register themselves with ``@register("name")``
when their module is imported.
"""

from typing import Callable

from agent.core.config_loader import OutputConfig


Converter = Callable[[object, OutputConfig], dict | None]

_REGISTRY: dict[str, Converter] = {}


def register(name: str):
    """Decorator that registers a converter under ``name``.

    Raises:
        ValueError: The name is already registered.
    """

    def decorator(func: Converter) -> Converter:

        # Fail at import time rather than silently replacing a converter.
        if name in _REGISTRY:
            raise ValueError(f"Duplicate converter: {name}")

        _REGISTRY[name] = func

        return func

    return decorator


def get_converter(name: str) -> Converter:
    """Return the converter registered under ``name``.

    Raises:
        ValueError: No converter has that name.
    """

    if name not in _REGISTRY:
        raise ValueError(f"Unknown converter: {name}")

    return _REGISTRY[name]


def list_converters() -> list[str]:
    """Names of all registered converters, sorted."""

    return sorted(_REGISTRY)
