"""Schema and fixture tests for order, inventory and rider events."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from tests.contracts.validator import (
    EventContractError,
    duplicate_event_ids,
    validate_event,
)

HERE = Path(__file__).parent
VALID_FIXTURES = HERE / "fixtures" / "valid"
INVALID_FIXTURES = HERE / "fixtures" / "invalid"
TOPIC_BY_PREFIX = {
    "order_event": "order_event",
    "inventory_event": "inventory_event",
    "rider_location": "rider_location",
}


def _read_json(path: Path):
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("fixture_name", "topic"),
    [
        ("order_event.json", "order_event"),
        ("inventory_event.json", "inventory_event"),
        ("rider_location.json", "rider_location"),
    ],
)
def test_valid_topic_fixtures_match_contract(fixture_name: str, topic: str) -> None:
    event = _read_json(VALID_FIXTURES / fixture_name)
    validate_event(event, topic)


@pytest.mark.unit
@pytest.mark.parametrize(
    ("fixture_name", "topic"),
    [
        ("order_event_bad_quantity.json", "order_event"),
        ("inventory_event_bad_reason.json", "inventory_event"),
        ("rider_location_bad_latitude.json", "rider_location"),
    ],
)
def test_invalid_topic_fixtures_are_rejected(fixture_name: str, topic: str) -> None:
    event = _read_json(INVALID_FIXTURES / fixture_name)
    with pytest.raises(EventContractError):
        validate_event(event, topic)


@pytest.mark.unit
def test_valid_fixture_event_ids_are_unique() -> None:
    events = [_read_json(path) for path in sorted(VALID_FIXTURES.glob("*.json"))]
    assert duplicate_event_ids(events) == []


@pytest.mark.unit
def test_duplicate_event_id_is_detected() -> None:
    first = _read_json(VALID_FIXTURES / "order_event.json")
    duplicate = dict(first)
    duplicate["event_type"] = "order_updated"
    assert duplicate_event_ids([first, duplicate]) == [first["event_id"]]


@pytest.mark.unit
def test_non_utc_timestamp_is_rejected() -> None:
    event = _read_json(VALID_FIXTURES / "order_event.json")
    event["event_time"] = "2026-12-12T18:00:00+05:30"
    with pytest.raises(EventContractError, match="UTC"):
        validate_event(event, "order_event")


@pytest.mark.unit
def test_unknown_topic_is_rejected() -> None:
    with pytest.raises(EventContractError, match="Unsupported"):
        validate_event({}, "unknown_topic")
