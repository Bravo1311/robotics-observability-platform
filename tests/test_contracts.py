
import json
from pathlib import Path

import pytest
from jsonschema import Draft202012Validator, FormatChecker
from jsonschema.exceptions import ValidationError


CONTRACTS_DIR = Path(__file__).resolve().parents[1] / "contracts"

FORMAT_CHECKER = FormatChecker()


def load_json(path):
    with path.open(encoding="utf-8") as file:
        return json.load(file)


ENVELOPE_SCHEMA = load_json(
    CONTRACTS_DIR / "envelope.schema.json"
)

TOPIC_MAPPING = load_json(
    CONTRACTS_DIR / "topic_mapping.json"
)

EXAMPLE_FILES = sorted(
    (CONTRACTS_DIR / "examples").glob("*.json")
)

ENVELOPE_VALIDATOR = Draft202012Validator(
    ENVELOPE_SCHEMA,
    format_checker=FORMAT_CHECKER
)


def validate_event(event):
    ENVELOPE_VALIDATOR.validate(event)

    event_type = event["event_type"]
    config = TOPIC_MAPPING["events"].get(event_type)

    if config is None:
        raise ValidationError(
            f"Unsupported event type: {event_type}"
        )

    payload_schema = load_json(
        CONTRACTS_DIR / config["payload_schema"]
    )

    payload_validator = Draft202012Validator(
        payload_schema,
        format_checker=FORMAT_CHECKER
    )

    payload_validator.validate(event["payload"])


# --------------------------------------------------
# Schema integrity tests
# --------------------------------------------------

def test_envelope_schema_integrity():
    Draft202012Validator.check_schema(ENVELOPE_SCHEMA)


@pytest.mark.parametrize(
    "event_type",
    TOPIC_MAPPING["events"]
)
def test_payload_schema_integrity(event_type):
    config = TOPIC_MAPPING["events"][event_type]

    schema = load_json(
        CONTRACTS_DIR / config["payload_schema"]
    )

    Draft202012Validator.check_schema(schema)


# --------------------------------------------------
# Positive validation tests
# --------------------------------------------------

def test_example_coverage():
    example_types = [
        load_json(path)["event_type"]
        for path in EXAMPLE_FILES
    ]

    assert len(example_types) == len(set(example_types))
    assert set(example_types) == set(TOPIC_MAPPING["events"])


@pytest.mark.parametrize(
    "example_path",
    EXAMPLE_FILES,
    ids=lambda path: path.stem
)
def test_valid_event(example_path):
    event = load_json(example_path)

    validate_event(event)


# --------------------------------------------------
# Negative envelope tests
# --------------------------------------------------

@pytest.mark.parametrize(
    "field",
    ENVELOPE_SCHEMA["required"]
)
def test_missing_required_field(field):
    event = load_json(
        CONTRACTS_DIR / "examples/position.json"
    )

    del event[field]

    with pytest.raises(ValidationError):
        validate_event(event)


@pytest.mark.parametrize(
    "field,invalid_value",
    [
        ("event_id", "invalid-uuid"),
        ("schema_version", 2),
        ("agent_id", ""),
        ("agent_id", "invalid agent"),
        ("timestamp", "invalid-timestamp"),
        ("event_type", "unknown.position"),
        ("event_type", "telemetry.unknown"),
        ("correlation_id", "invalid-uuid"),
        ("payload", "invalid-payload")
    ]
)
def test_invalid_envelope_field(field, invalid_value):
    event = load_json(
        CONTRACTS_DIR / "examples/position.json"
    )

    event[field] = invalid_value

    with pytest.raises(ValidationError):
        validate_event(event)


def test_unexpected_envelope_field():
    event = load_json(
        CONTRACTS_DIR / "examples/position.json"
    )

    event["unexpected"] = True

    with pytest.raises(ValidationError):
        validate_event(event)


# --------------------------------------------------
# Negative payload tests
# --------------------------------------------------

@pytest.mark.parametrize(
    "field,invalid_value",
    [
        ("x", "12.4"),
        ("y", None),
        ("z", []),
        ("frame_id", "invalid_frame")
    ]
)
def test_invalid_position_payload(field, invalid_value):
    event = load_json(
        CONTRACTS_DIR / "examples/position.json"
    )

    event["payload"][field] = invalid_value

    with pytest.raises(ValidationError):
        validate_event(event)


@pytest.mark.parametrize("percentage", [-1, 101])
def test_invalid_battery_percentage(percentage):
    event = load_json(
        CONTRACTS_DIR / "examples/battery.json"
    )

    event["payload"]["percentage"] = percentage

    with pytest.raises(ValidationError):
        validate_event(event)


@pytest.mark.parametrize("timeout_ms", [0, 99, 30001])
def test_invalid_diagnostic_timeout(timeout_ms):
    event = load_json(
        CONTRACTS_DIR / "examples/diagnostic_request.json"
    )

    event["payload"]["timeout_ms"] = timeout_ms

    with pytest.raises(ValidationError):
        validate_event(event)


def test_success_response_without_data():
    event = load_json(
        CONTRACTS_DIR / "examples/diagnostic_response.json"
    )

    del event["payload"]["data"]

    with pytest.raises(ValidationError):
        validate_event(event)


def test_success_response_with_error():
    event = load_json(
        CONTRACTS_DIR / "examples/diagnostic_response.json"
    )

    event["payload"]["error"] = "Unexpected error"

    with pytest.raises(ValidationError):
        validate_event(event)


def test_error_response_without_error_message():
    event = load_json(
        CONTRACTS_DIR / "examples/diagnostic_response.json"
    )

    event["payload"]["status"] = "error"
    del event["payload"]["data"]

    with pytest.raises(ValidationError):
        validate_event(event)


def test_valid_error_response():
    event = load_json(
        CONTRACTS_DIR / "examples/diagnostic_response.json"
    )

    event["payload"] = {
        "diagnostic_type": "system",
        "status": "error",
        "error": "Diagnostic information unavailable"
    }

    validate_event(event)
