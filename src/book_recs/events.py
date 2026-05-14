"""Validation helpers for book rating events."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
from typing import Any


MIN_RATING = 0.5
MAX_RATING = 5.0


@dataclass(frozen=True)
class Interaction:
    """A single normalized user-book interaction."""

    user_id: int
    item_id: int
    rating: float
    timestamp: datetime

    def to_json_dict(self) -> dict[str, Any]:
        return {
            "user_id": self.user_id,
            "item_id": self.item_id,
            "rating": self.rating,
            "timestamp": self.timestamp.astimezone(timezone.utc).isoformat(),
        }


def parse_timestamp(value: Any) -> datetime:
    """Parse ISO-8601 or unix timestamps into timezone-aware datetimes."""

    if isinstance(value, (int, float)):
        return datetime.fromtimestamp(float(value), tz=timezone.utc)
    if not isinstance(value, str) or not value.strip():
        raise ValueError("timestamp must be a non-empty string or unix epoch")

    clean_value = value.strip()
    if clean_value.endswith("Z"):
        clean_value = f"{clean_value[:-1]}+00:00"
    parsed = datetime.fromisoformat(clean_value)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


def parse_event(payload: str | bytes) -> tuple[Interaction | None, str | None]:
    """Parse and validate a JSON Kafka event.

    Returns (interaction, None) for valid records and (None, reason) for
    malformed or semantically invalid records.
    """

    try:
        if isinstance(payload, bytes):
            payload = payload.decode("utf-8")
        record = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        return None, f"malformed_json: {exc}"

    if not isinstance(record, dict):
        return None, "event must be a JSON object"

    required = ("user_id", "item_id", "rating", "timestamp")
    missing = [name for name in required if name not in record]
    if missing:
        return None, f"missing_fields: {','.join(missing)}"

    try:
        user_id = int(record["user_id"])
        item_id = int(record["item_id"])
        rating = float(record["rating"])
        timestamp = parse_timestamp(record["timestamp"])
    except (TypeError, ValueError) as exc:
        return None, f"invalid_type: {exc}"

    if user_id <= 0:
        return None, "user_id must be positive"
    if item_id <= 0:
        return None, "item_id must be positive"
    if rating < MIN_RATING or rating > MAX_RATING:
        return None, f"rating must be between {MIN_RATING} and {MAX_RATING}"

    return Interaction(user_id=user_id, item_id=item_id, rating=rating, timestamp=timestamp), None


def validate_rating_row(row: dict[str, Any]) -> tuple[dict[str, Any] | None, str | None]:
    """Validate a CSV-style row before it is sent to Kafka."""

    interaction, error = parse_event(json.dumps(row))
    if error:
        return None, error
    return interaction.to_json_dict(), None
