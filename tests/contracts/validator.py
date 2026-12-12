"""Validation helpers for the QuickCart v1 Kafka event contracts."""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from jsonschema import Draft202012Validator, FormatChecker

SCHEMA_DIR = Path(__file__).with_name("schemas")
TOPIC_SCHEMA_FILES = {
    "order_event": "order_event.schema.json",
    "inventory_event": "inventory_event.schema.json",
    "rider_location": "rider_location.schema.json",
}


class EventContractError(ValueError):
    """Raised when an event does not satisfy the agreed contract."""


def load_schema(topic: str) -> dict[str, Any]:
    """Load and sanity-check the JSON Schema for a supported topic."""
    try:
        schema_file = TOPIC_SCHEMA_FILES[topic]
    except KeyError as exc:
        raise EventContractError(f"Unsupported QuickCart topic: {topic}") from exc

    schema_path = SCHEMA_DIR / schema_file
    with schema_path.open("r", encoding="utf-8") as handle:
        schema = json.load(handle)
    Draft202012Validator.check_schema(schema)
    return schema


def _is_utc_timestamp(value: Any) -> bool:
    if not isinstance(value, str):
        return False
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return parsed.tzinfo is not None and parsed.utcoffset() == timezone.utc.utcoffset(parsed)


def validate_event(event: Any, topic: str) -> None:
    """Raise EventContractError when one event is invalid for its Kafka topic.

    The JSON Schema checks required fields, data types and value ranges. This
    function adds the project-specific requirement that event_time (and the
    order payload's requested_at) be expressed in UTC.
    """
    schema = load_schema(topic)
    validator = Draft202012Validator(schema, format_checker=FormatChecker())
    errors = sorted(validator.iter_errors(event), key=lambda error: list(error.absolute_path))
    if errors:
        messages = []
        for error in errors:
            location = ".".join(str(part) for part in error.absolute_path) or "<root>"
            messages.append(f"{location}: {error.message}")
        raise EventContractError("; ".join(messages))

    if not _is_utc_timestamp(event.get("event_time")):
        raise EventContractError("event_time must be an ISO-8601 UTC timestamp")

    if topic == "order_event" and not _is_utc_timestamp(event["payload"].get("requested_at")):
        raise EventContractError("payload.requested_at must be an ISO-8601 UTC timestamp")


def duplicate_event_ids(events: Iterable[dict[str, Any]]) -> list[str]:
    """Return duplicated event IDs, preserving first duplicate occurrence order."""
    seen: set[str] = set()
    duplicates: list[str] = []
    reported: set[str] = set()
    for event in events:
        event_id = event.get("event_id")
        if not isinstance(event_id, str) or not event_id:
            continue
        if event_id in seen and event_id not in reported:
            duplicates.append(event_id)
            reported.add(event_id)
        seen.add(event_id)
    return duplicates
