"""Unit tests for the ROS-independent agent modules.

These tests import only pure-Python agent code, so they run without ROS 2.
"""
import json
from pathlib import Path

import pytest
from jsonschema.exceptions import ValidationError

from agent.core.event_builder import EventBuilder
from agent.core.validator import EventValidator
from agent.transport.outgoing_buffer import OutgoingBuffer


CONTRACTS_DIR = Path(__file__).resolve().parents[1] / "contracts"
MAPPING_PATH = CONTRACTS_DIR / "topic_mapping.json"

builder = EventBuilder("robot_01")


def battery(percentage):
    return builder.build("health.battery", {"percentage": percentage})


def status(message):
    return builder.build("events.status", {
        "severity": "info",
        "code": "TEST",
        "message": message,
    })


@pytest.fixture
def buffer():
    return OutgoingBuffer(MAPPING_PATH, reliable_capacity=3)


@pytest.fixture(scope="module")
def validator():
    return EventValidator(CONTRACTS_DIR)


def drain(buffer):
    """Send everything, as a network thread would, and return the order."""
    sent = []

    while (event := buffer.peek()) is not None:
        sent.append(event)
        buffer.acknowledge(event)

    return sent


# --------------------------------------------------
# Outgoing buffer
# --------------------------------------------------

def test_latest_value_replaces_older_measurement(buffer):
    buffer.put(battery(85.0))
    buffer.put(battery(84.0))

    assert len(buffer) == 1
    assert buffer.peek()["payload"]["percentage"] == 84.0


def test_reliable_events_keep_fifo_order(buffer):
    events = [status("first"), status("second"), status("third")]

    for event in events:
        assert buffer.put(event)

    assert drain(buffer) == events


def test_full_reliable_queue_refuses_without_evicting(buffer):
    events = [status("1"), status("2"), status("3")]

    for event in events:
        buffer.put(event)

    assert buffer.put(status("overflow")) is False
    assert drain(buffer) == events


def test_peek_does_not_remove(buffer):
    event = status("retry me")
    buffer.put(event)

    assert buffer.peek() is event
    assert buffer.peek() is event
    assert len(buffer) == 1


def test_acknowledge_does_not_delete_newer_replacement(buffer):
    old, new = battery(85.0), battery(84.0)

    buffer.put(old)
    in_flight = buffer.peek()
    buffer.put(new)
    buffer.acknowledge(in_flight)

    assert buffer.peek() is new


def test_reliable_and_latest_alternate(buffer):
    s1, s2 = status("1"), status("2")
    b = battery(50.0)
    heartbeat = builder.build(
        "health.heartbeat",
        {"uptime_s": 1.0, "status": "operational"},
    )

    for event in (s1, s2, b, heartbeat):
        buffer.put(event)

    assert drain(buffer) == [s1, b, s2, heartbeat]


def test_discard_latest_keeps_reliable_queue(buffer):
    s = status("keep me")

    buffer.put(s)
    buffer.put(battery(50.0))

    assert buffer.discard_latest() == 1
    assert drain(buffer) == [s]


# --------------------------------------------------
# Event builder and validator
# --------------------------------------------------

def test_built_event_passes_validation(validator):
    validator.validate(battery(50.0))


def test_source_is_agent_id():
    event = battery(50.0)

    assert event["source"] == "robot_01"
    assert event["target"] == "ground"


def test_event_ids_are_unique():
    assert battery(50.0)["event_id"] != battery(50.0)["event_id"]


@pytest.mark.parametrize("bad_value", [float("nan"), float("inf")])
def test_non_finite_numbers_are_rejected(validator, bad_value):
    event = builder.build(
        "health.battery",
        {"percentage": 50.0, "voltage": bad_value},
    )

    with pytest.raises(ValidationError, match=r"\$\.payload\.voltage"):
        validator.validate(event)


def test_invalid_timestamp_is_rejected(validator):
    event = battery(50.0)
    event["timestamp"] = "not-a-time"

    with pytest.raises(ValidationError):
        validator.validate(event)


def test_valid_event_serializes_to_strict_json(validator):
    event = battery(50.0)
    validator.validate(event)

    json.dumps(event, allow_nan=False)
