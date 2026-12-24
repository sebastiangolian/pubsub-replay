"""The recording file: one Pub/Sub message per line (JSONL), editable by hand.

The payload is stored in the most readable form that round-trips exactly:

- ``"encoding": "json"``: the payload is a UTF-8 JSON object or array and ``data`` holds the parsed value,
- ``"encoding": "text"``: the payload is any other UTF-8 text and ``data`` holds the string,
- ``"encoding": "base64"``: anything else, ``data`` holds base64.

A ``json`` payload is re-serialized on replay, so its bytes may differ in whitespace from the original
(the value is the same). Use ``--raw`` when recording if byte-exact payloads matter.
"""

from __future__ import annotations

import base64
import json
import re
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field, replace
from decimal import Decimal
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
                value = _load_exact(text)
            except (ValueError, RecursionError):
                value = None
            # Only objects and arrays: a bare scalar like " 1e2 " would not survive the round trip.
            if isinstance(value, dict | list):
                return "json", value
            return "text", text
    return "base64", base64.b64encode(data).decode("ascii")


def _load_exact(text: str) -> Any:
    """Parse JSON, but refuse what Python cannot hold without changing the value.

    That is numbers beyond float precision, NaN and Infinity, repeated keys and unpaired surrogates.
    """

    def exact_float(literal: str) -> float:
        number = float(literal)
        if Decimal(literal) != Decimal(repr(number)):
            raise ValueError(f"{literal} does not fit a float")
        return number

    def refuse_constant(name: str) -> None:
        raise ValueError(f"{name} is not JSON")

    def unique_keys(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        value = dict(pairs)
        if len(value) != len(pairs):
            raise ValueError("repeated key")
        return value

    value = json.loads(
        text, parse_float=exact_float, parse_constant=refuse_constant, object_pairs_hook=unique_keys
    )
    if "\\u" in text:
        json.dumps(value, ensure_ascii=False).encode("utf-8")  # fails on an unpaired surrogate
    return value


def decode_payload(encoding: str, value: Any) -> bytes:
    if encoding == "json":
        return json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if not isinstance(value, str):
        raise ValueError(f'"data" must be a string when "encoding" is "{encoding}"')
    if encoding == "text":
        return value.encode("utf-8")
    if encoding == "base64":
        try:
            return base64.b64decode(value, validate=True)
        except ValueError as e:
            raise ValueError(f'"data" is not valid base64: {e}') from None
    raise ValueError(f'unknown "encoding": {encoding!r} (use json, text or base64)')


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


FIELDS = {"message_id", "publish_time", "ordering_key", "attributes", "encoding", "data"}


def record_to_event(record: Any) -> Event:
    """Read one line of a recording. It may be written by hand, so mistakes get an error, not a guess."""
    if not isinstance(record, dict):
        raise ValueError("expected a JSON object with a message")
    if unknown := sorted(record.keys() - FIELDS):
        raise ValueError(f"unknown field(s): {', '.join(unknown)} (known: {', '.join(sorted(FIELDS))})")
    if "data" not in record:
        raise ValueError('"data" is missing')
    value = record["data"]
    encoding = record.get("encoding") or ("json" if isinstance(value, dict | list) else "text")
    attributes = record.get("attributes") or {}
    if not isinstance(attributes, dict):
        raise ValueError('"attributes" must be an object')
    return Event(
        data=decode_payload(encoding, value),
        attributes={k: _as_string(v, f'attribute "{k}"') for k, v in attributes.items()},
        ordering_key=_as_string(record.get("ordering_key"), '"ordering_key"', default=""),
        message_id=_as_string(record.get("message_id"), '"message_id"', default=""),
        publish_time=_as_string(record.get("publish_time"), '"publish_time"', default=""),
    )


def _as_string(value: Any, name: str, default: str | None = None) -> str:
    """Pub/Sub has only string metadata; accept a bare number or boolean, spelled as in JSON."""
    if isinstance(value, str):
        return value
    if value is None and default is not None:
        return default
    if isinstance(value, bool | int | float):
        return json.dumps(value)
    raise ValueError(f"{name} must be a string")


def check_output(path: Path, *, append: bool = False, overwrite: bool = False) -> None:
    """Fail before anything is pulled if ``path`` cannot be written or holds a recording to keep."""
    if path.is_dir():
        raise ValueError(f"{path} is a directory")
    if not path.parent.is_dir():
        raise ValueError(f"directory {path.parent} does not exist")
    if not append and not overwrite and path.exists() and path.stat().st_size:
        raise ValueError(f"{path} already exists: pass --append or --overwrite, or choose another file")


def write_recording(path: Path, events: Iterable[Event], *, raw: bool = False, append: bool = False) -> int:
    """Write ``events`` as they come. The file is opened with the first one, so a pull that fails or
    finds nothing leaves an existing recording as it was."""
    count = 0
    f = None
    try:
        for event in events:
            line = json.dumps(event_to_record(event, raw=raw), ensure_ascii=False) + "\n"
            if f is None:
                separator = "\n" if append and _lacks_final_newline(path) else ""
                f = path.open("a" if append else "w", encoding="utf-8")
                f.write(separator)
            f.write(line)
            f.flush()  # a long tap can be stopped at any time; keep what is already recorded
            count += 1
    finally:
        if f is not None:
            f.close()
    return count


def _lacks_final_newline(path: Path) -> bool:
    return path.exists() and path.read_bytes()[-1:] not in (b"", b"\n")


def read_recording(path: Path) -> list[Event]:
    events = []
    try:
        lines = path.read_text(encoding="utf-8").split("\n")
    except UnicodeDecodeError:
        raise ValueError(f"{path} is not a recording: it is not UTF-8 text") from None
    for line_no, line in enumerate(lines, start=1):
        if not line.strip() or line.lstrip().startswith("//"):
            continue
        try:
            events.append(record_to_event(json.loads(line)))
        except ValueError as e:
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
    value = _redactable(event)
    # A payload without the keys keeps its exact bytes.
    if value is not None and (redacted := redact(value, keys)) != value:
        data = json.dumps(redacted, separators=(",", ":")).encode("utf-8")
    else:
        data = event.data
    return replace(event, data=data, attributes=attributes)


def _redactable(event: Event) -> dict | list | None:
    try:
        value = json.loads(event.data)
    except (ValueError, RecursionError):
        return None
    return value if isinstance(value, dict | list) else None


def can_redact(event: Event) -> bool:
    """Whether redaction can look inside the payload; otherwise only the attributes are redacted."""
    return not event.data or _redactable(event) is not None


def preview(event: Event, width: int = 60) -> str:
    encoding, value = encode_payload(event.data)
    text = json.dumps(value, ensure_ascii=False) if encoding == "json" else str(value)
    return text if len(text) <= width else text[: width - 1] + "…"


def iter_selected(events: list[Event], selection: str | None) -> Iterator[Event]:
    """Yield events picked by a selection like ``"0,2-4,7-"`` (0-based, inclusive ranges)."""
    if not selection:
        yield from events
        return
    for part in selection.split(","):
        match = re.fullmatch(r"\s*(\d+)\s*(?:(-)\s*(\d*)\s*)?", part)
        if not match:
            raise ValueError(f"cannot read the selection {part.strip()!r}: use e.g. 0,2-4,7-")
        first, dash, end = match.groups()
        start = int(first)
        last = int(end) if end else len(events) - 1 if dash else start
        for i in (start, last):
            if not 0 <= i < len(events):
                raise IndexError(f"message {i} does not exist: the recording has {len(events)} message(s)")
        if last < start:
            raise ValueError(f"the selection {part.strip()!r} runs backwards")
        yield from events[start : last + 1]
