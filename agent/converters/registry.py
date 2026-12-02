from typing import Callable

from agent.core.config_loader import OutputConfig


Converter = Callable[[object, OutputConfig], dict | None]

_REGISTRY: dict[str, Converter] = {}


def register(name: str):

    def decorator(func: Converter) -> Converter:

        if name in _REGISTRY:
            raise ValueError(f"Duplicate converter: {name}")

        _REGISTRY[name] = func

        return func

    return decorator


def get_converter(name: str) -> Converter:

    if name not in _REGISTRY:
        raise ValueError(f"Unknown converter: {name}")

    return _REGISTRY[name]


def list_converters() -> list[str]:
    return sorted(_REGISTRY)