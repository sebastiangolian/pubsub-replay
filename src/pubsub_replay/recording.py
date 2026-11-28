"""The recording file: one Pub/Sub message per line (JSONL), editable by hand.

The payload is stored in the most readable form that round-trips exactly:

- ``"encoding": "json"``: the payload is a UTF-8 JSON object or array and ``data`` holds the parsed value,
- ``"encoding": "text"``: the payload is UTF-8 text and ``data`` holds the string,
- ``"encoding": "base64"``: anything else, ``data`` holds base64.

A ``json`` payload is re-serialized on replay, so its bytes may differ in whitespace from the original
(the value is the same). Use ``--raw`` when recording if byte-exact payloads matter.
"""

from __future__ import annotations

import base64
import json
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

REDACTED = "***REDACTED***"


@dataclass
class Event:
    data: bytes
    attributes: dict[str, str] = field(default_factory=dict)
    ordering_key: str = ""
    message_id: str = ""
    publish_time: str = ""


def encode_payload(data: bytes, *, raw: bool = False) -> tuple[str, Any]:
    """Return ``(encoding, value)`` for storing ``data`` in a recording."""
    if not raw:
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            pass
        else:
            try:
                value = json.loads(text)
            except ValueError:
                value = None
            # Only objects and arrays: a bare scalar like " 1e2 " would not survive the round trip.
            if isinstance(value, dict | list):
                return "json", value
            return "text", text
    return "base64", base64.b64encode(data).decode("ascii")


def decode_payload(encoding: str, value: Any) -> bytes:
    if encoding == "json":
        return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if encoding == "text":
        return str(value).encode("utf-8")
    if encoding == "base64":
        return base64.b64decode(value)
    raise ValueError(f"Unknown payload encoding: {encoding!r}")


def event_to_record(event: Event, *, raw: bool = False) -> dict[str, Any]:
    encoding, value = encode_payload(event.data, raw=raw)
    return {
        "message_id": event.message_id,
        "publish_time": event.publish_time,
        "ordering_key": event.ordering_key,
        "attributes": event.attributes,
        "encoding": encoding,
        "data": value,
    }


def record_to_event(record: dict[str, Any]) -> Event:
    return Event(
        data=decode_payload(record.get("encoding", "base64"), record.get("data", "")),
        attributes={str(k): str(v) for k, v in (record.get("attributes") or {}).items()},
        ordering_key=record.get("ordering_key", ""),
        message_id=record.get("message_id", ""),
        publish_time=record.get("publish_time", ""),
    )


def write_recording(path: Path, events: Iterable[Event], *, raw: bool = False) -> int:
    count = 0
    with path.open("w", encoding="utf-8") as f:
        for event in events:
            f.write(json.dumps(event_to_record(event, raw=raw), ensure_ascii=False) + "\n")
            f.flush()  # a long tap can be stopped at any time; keep what is already recorded
            count += 1
    return count


def read_recording(path: Path) -> list[Event]:
    events = []
    with path.open(encoding="utf-8") as f:
        for line_no, line in enumerate(f, start=1):
            if not line.strip() or line.lstrip().startswith("//"):
                continue
            try:
                events.append(record_to_event(json.loads(line)))
            except (ValueError, TypeError) as e:
                raise ValueError(f"{path}:{line_no}: {e}") from e
    return events


def redact(value: Any, keys: set[str]) -> Any:
    """Replace the values of the given keys anywhere in a JSON-like structure."""
    if isinstance(value, dict):
        return {k: REDACTED if k in keys else redact(v, keys) for k, v in value.items()}
    if isinstance(value, list):
        return [redact(v, keys) for v in value]
    return value


def redact_event(event: Event, keys: set[str]) -> Event:
    """Redact ``keys`` in the attributes and, for JSON payloads, in the payload."""
    if not keys:
        return event
    attributes = {k: REDACTED if k in keys else v for k, v in event.attributes.items()}
    encoding, value = encode_payload(event.data)
    data = decode_payload("json", redact(value, keys)) if encoding == "json" else event.data
    return Event(data, attributes, event.ordering_key, event.message_id, event.publish_time)


def preview(event: Event, width: int = 60) -> str:
    encoding, value = encode_payload(event.data)
    text = json.dumps(value, ensure_ascii=False) if encoding == "json" else str(value)
    return text if len(text) <= width else text[: width - 1] + "…"


def iter_selected(events: list[Event], selection: str | None) -> Iterator[Event]:
    """Yield events picked by a selection like ``"0,2-4"`` (0-based, inclusive ranges)."""
    if not selection:
        yield from events
        return
    for part in selection.split(","):
        part = part.strip()
        if "-" in part:
            start, end = (int(x) for x in part.split("-", 1))
            indexes = range(start, end + 1)
        else:
            indexes = range(int(part), int(part) + 1)
        for i in indexes:
            if not 0 <= i < len(events):
                raise IndexError(
                    f"Selection index {i} is out of range (recording has {len(events)} messages)"
                )
            yield events[i]
