"""Checks events against the JSON Schema contracts before they are sent.

Validation happens on the agent so that a malformed event is caught where
it was produced, with a clear error, rather than downstream.
"""

import json
import math
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker
from jsonschema.exceptions import ValidationError


def find_non_finite(value, path: str = "$") -> str | None:
    """Return the path of the first NaN or infinite number, or None.

    JSON has no NaN or Infinity, and JSON Schema does not reject them, so
    they are searched for explicitly. Paths look like ``$.payload.voltage``.
    """

    if isinstance(value, float):
        return None if math.isfinite(value) else path

    if isinstance(value, dict):
        children = value.items()
    elif isinstance(value, list):
        children = enumerate(value)
    else:
        return None

    for key, child in children:
        found = find_non_finite(child, f"{path}.{key}")
        if found is not None:
            return found

    return None


class EventValidator:
    """Validates the envelope and the payload of each event."""

    def __init__(self, contracts_dir: str | Path):
        """Load the envelope schema and one payload schema per event type.

        Raises:
            RuntimeError: Format checking for timestamps or UUIDs is
                unavailable because a dependency is missing.
        """

        contracts_dir = Path(contracts_dir)

        format_checker = FormatChecker()

        # jsonschema silently skips formats whose helper package is missing.
        for required_format in ("date-time", "uuid"):
            if required_format not in format_checker.checkers:
                raise RuntimeError(
                    f"'{required_format}' validation unavailable: "
                    "install agent/requirements.txt"
                )

        with (contracts_dir / "envelope.schema.json").open() as file:
            envelope_schema = json.load(file)

        self._envelope_validator = Draft202012Validator(
            envelope_schema,
            format_checker=format_checker,
        )

        with (contracts_dir / "topic_mapping.json").open() as file:
            mapping = json.load(file)

        # event_type -> validator for that type's payload
        self._payload_validators = {}

        for event_type, config in mapping["events"].items():

            schema_path = contracts_dir / config["payload_schema"]

            with schema_path.open() as file:
                schema = json.load(file)

            self._payload_validators[event_type] = (
                Draft202012Validator(
                    schema,
                    format_checker=format_checker,
                )
            )

    def validate(self, event: dict) -> None:
        """Raise ValidationError if the event breaks its contract."""

        self._envelope_validator.validate(event)

        event_type = event["event_type"]

        if event_type not in self._payload_validators:
            raise ValidationError(
                f"Unsupported event type: {event_type}"
            )

        self._payload_validators[event_type].validate(
            event["payload"]
        )

        bad_path = find_non_finite(event)

        if bad_path is not None:
            raise ValidationError(f"Non-finite number at {bad_path}")
