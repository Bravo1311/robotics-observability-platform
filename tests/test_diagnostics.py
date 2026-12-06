"""Unit tests for agent/diagnostics.py.

Every response is wrapped in an envelope and checked against the
contracts, exactly as the adapter does before sending.
"""
from pathlib import Path

import pytest

from agent.core.event_builder import EventBuilder
from agent.core.validator import EventValidator
from agent.diagnostics import Diagnostics


CONTRACTS_DIR = Path(__file__).resolve().parents[1] / "contracts"

builder = EventBuilder("robot_01")


@pytest.fixture(scope="module")
def validator():
    return EventValidator(CONTRACTS_DIR)


@pytest.fixture
def diagnostics():
    return Diagnostics(["health.battery", "telemetry.position"])


def assert_valid_response(validator, payload):
    event = builder.build(
        "responses.diagnostics",
        payload,
        correlation_id="00000000-0000-4000-8000-000000000000",
    )
    validator.validate(event)


@pytest.mark.parametrize("diagnostic_type", ["system", "software", "sensors"])
def test_collectors_succeed_with_valid_responses(
    validator, diagnostics, diagnostic_type
):
    payload = diagnostics.run(diagnostic_type)

    assert payload["status"] == "success"
    assert payload["diagnostic_type"] == diagnostic_type
    assert_valid_response(validator, payload)


def test_battery_without_data_is_a_valid_error(validator, diagnostics):
    payload = diagnostics.run("battery")

    assert payload["status"] == "error"
    assert "data" not in payload
    assert_valid_response(validator, payload)


def test_battery_reports_last_reading(validator, diagnostics):
    diagnostics.record("health.battery", {"percentage": 70.0})
    diagnostics.record("health.battery", {"percentage": 69.0})

    payload = diagnostics.run("battery")

    assert payload["data"]["last_reading"] == {"percentage": 69.0}
    assert payload["data"]["age_s"] >= 0
    assert_valid_response(validator, payload)


def test_sensors_marks_never_seen_streams(diagnostics):
    diagnostics.record("health.battery", {"percentage": 70.0})

    data = diagnostics.run("sensors")["data"]

    assert data["health.battery"]["age_s"] >= 0
    assert data["telemetry.position"]["age_s"] is None


def test_unknown_type_is_unsupported(diagnostics):
    payload = diagnostics.run("filesystem")

    assert payload["status"] == "unsupported"
    assert "data" not in payload
