"""The recording file: one Pub/Sub message per line (JSONL), editable by hand.

The payload is stored in the most readable form that round-trips exactly:

- ``"encoding": "json"``: the payload is a UTF-8 JSON object or array and ``data`` holds the parsed value,
- ``"encoding": "text"``: the payload is any other UTF-8 text and ``data`` holds the string,
- ``"encoding": "protobuf"`` or ``"avro"``: the payload is binary and ``data`` holds it as JSON, converted
  with the schema that ``"schema"`` names. The schema is on a line of its own,
- ``"encoding": "base64"``: anything else, ``data`` holds base64.

A ``json`` payload is re-serialized on replay, so its bytes may differ in whitespace from the original
(the value is the same). Use ``--raw`` when recording if byte-exact payloads matter.
"""

from __future__ import annotations

import base64
import json
import re
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from decimal import Decimal
from pathlib import Path
from typing import Any

from .schemas import CODECS, REDACTED, Schema


@dataclass
class Event:
    data: bytes
    attributes: dict[str, str] = field(default_factory=dict)
    ordering_key: str = ""
    message_id: str = ""
    publish_time: str = ""
    schema: Schema | None = None  # set when ``data`` is binary and the schema can read it


def encode_payload(data: bytes, *, raw: bool = False) -> tuple[str, Any]:
    """Return ``(encoding, value)`` for storing ``data`` in a recording."""
    if not raw:
        try:
            text = data.decode("utf-8")
        except UnicodeDecodeError:
            pass
        else:
            try:
                value = load_exact(text)
            except (ValueError, RecursionError):
                value = None
            # Only objects and arrays: a bare scalar like " 1e2 " would not survive the round trip.
            if isinstance(value, dict | list):
                return "json", value
            return "text", text
    return "base64", base64.b64encode(data).decode("ascii")


def load_exact(text: str) -> Any:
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
        try:
            return json.dumps(value, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode(
                "utf-8"
            )
        except UnicodeEncodeError:
            raise ValueError('"data" has an unpaired surrogate') from None
    if not isinstance(value, str):
        raise ValueError(f'"data" must be a string when "encoding" is "{encoding}"')
    if encoding == "text":
        return value.encode("utf-8")
    if encoding == "base64":
        try:
            return base64.b64decode(value, validate=True)
        except ValueError as e:
            raise ValueError(f'"data" is not valid base64: {e}') from None
    raise ValueError(f'unknown "encoding": {encoding!r} (use json, text, base64, protobuf or avro)')


def event_payload(event: Event, *, raw: bool = False) -> tuple[str, Any]:
    """Like ``encode_payload``, but reads a binary payload with the event's schema."""
    if event.schema and not raw:
        return event.schema.type, event.schema.codec.decode(event.data)
    return encode_payload(event.data, raw=raw)


def event_to_record(event: Event, *, raw: bool = False) -> dict[str, Any]:
    encoding, value = event_payload(event, raw=raw)
    return {
        "message_id": event.message_id,
        "publish_time": event.publish_time,
        "ordering_key": event.ordering_key,
        "attributes": event.attributes,
        "encoding": encoding,
        **({"schema": event.schema.name} if event.schema and not raw else {}),
        "data": value,
    }


FIELDS = {"message_id", "publish_time", "ordering_key", "attributes", "encoding", "schema", "data"}
SCHEMA_FIELDS = {"schema", "type", "definition"}


def record_to_event(record: Any, schemas: dict[str, Schema] | None = None) -> Event:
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
    schema = None
    if encoding in CODECS:
        schema = (schemas or {}).get(str(record.get("schema")))
        if schema is None or schema.type != encoding:
            raise ValueError(f'"schema" must name the {encoding} schema on another line of the file')
        data = schema.codec.encode(value)
    else:
        data = decode_payload(encoding, value)
    return Event(
        data=data,
        attributes={k: _as_string(v, f'attribute "{k}"') for k, v in attributes.items()},
        ordering_key=_as_string(record.get("ordering_key"), '"ordering_key"', default=""),
        message_id=_as_string(record.get("message_id"), '"message_id"', default=""),
        publish_time=_as_string(record.get("publish_time"), '"publish_time"', default=""),
        schema=schema,
    )


def _record_to_schema(record: dict[str, Any]) -> Schema:
    if record.keys() != SCHEMA_FIELDS or not all(isinstance(value, str) for value in record.values()):
        raise ValueError(f"a schema line needs exactly these strings: {', '.join(sorted(SCHEMA_FIELDS))}")
    return Schema(record["schema"], record["type"], record["definition"])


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


def write_recording(
    path: Path,
    events: Iterable[Event],
    *,
    raw: bool = False,
    append: bool = False,
    written: Callable[[Event], None] = lambda event: None,
) -> int:
    """Write ``events`` as they come. The file is opened with the first one, so a pull that fails or
    finds nothing leaves an existing recording as it was. ``written`` is told about each event in the file."""
    count = 0
    f = None
    schemas = set()
    try:
        for event in events:
            line = json.dumps(event_to_record(event, raw=raw), ensure_ascii=False) + "\n"
            if f is None:
                separator = "\n" if append and _lacks_final_newline(path) else ""
                f = path.open("a" if append else "w", encoding="utf-8")
                f.write(separator)
            if event.schema and not raw and event.schema not in schemas:
                schemas.add(event.schema)
                f.write(json.dumps({"schema": event.schema.name, **_schema_body(event.schema)}) + "\n")
            f.write(line)
            f.flush()  # a long tap can be stopped at any time; keep what is already recorded
            count += 1
            written(event)
    finally:
        if f is not None:
            f.close()
    return count


def _schema_body(schema: Schema) -> dict[str, str]:
    return {"type": schema.type, "definition": schema.definition}


def _lacks_final_newline(path: Path) -> bool:
    return path.exists() and path.read_bytes()[-1:] not in (b"", b"\n")


def read_recording(path: Path) -> list[Event]:
    try:
        lines = path.read_text(encoding="utf-8").split("\n")
    except UnicodeDecodeError:
        raise ValueError(f"{path} is not a recording: it is not UTF-8 text") from None
    schemas: dict[str, Schema] = {}
    records = []
    for line_no, line in enumerate(lines, start=1):
        if not line.strip() or line.lstrip().startswith("//"):
            continue
        with _naming_the_line(path, line_no):
            record = json.loads(line)
            if isinstance(record, dict) and "definition" in record:
                schema = _record_to_schema(record)
                schemas[schema.name] = schema
            else:
                records.append((line_no, record))
    events = []
    for line_no, record in records:
        with _naming_the_line(path, line_no):
            events.append(record_to_event(record, schemas))
    return events


@contextmanager
def _naming_the_line(path: Path, line_no: int) -> Iterator[None]:
    try:
        yield
    except ValueError as e:
        raise ValueError(f"{path}:{line_no}: {e}") from e


def redact_event(event: Event, keys: set[str], unread: Callable[[Event], None] = lambda event: None) -> Event:
    """Mask ``keys`` in the attributes and in the payload, if it is JSON or has a schema.

    ``unread`` is told about an event whose payload is neither and so was not looked into. A payload with a
    schema that has no masked form is replaced as a whole.
    """
    if not keys:
        return event
    event = replace(event, attributes={k: REDACTED if k in keys else v for k, v in event.attributes.items()})
    if event.schema:
        try:
            data = event.schema.codec.redact(event.data, keys)
            if event.schema.codec.survives(data):
                return replace(event, data=data)
        except Exception:  # whatever went wrong, the payload must not get out as it is
            pass
        return replace(event, data=REDACTED.encode(), schema=None)
    redacted = _redact_json(event.data, keys)
    if redacted is None:
        if event.data:
            unread(event)
        return event
    return replace(event, data=redacted)


class _Literal(str):
    """A number exactly as it was written."""


class _Members(list):
    """The ``(key, value)`` pairs of a JSON object, repeated keys included."""


def _redact_json(data: bytes, keys: set[str]) -> bytes | None:
    """Mask ``keys`` anywhere in a JSON object or array and keep everything else as it is written.

    Returns None if ``data`` is not one.
    """

    found = False

    def mask(value: Any) -> Any:
        nonlocal found
        if isinstance(value, _Members):
            found = found or any(k in keys for k, _ in value)
            return _Members((k, REDACTED if k in keys else mask(v)) for k, v in value)
        return [mask(item) for item in value] if isinstance(value, list) else value

    def dump(value: Any) -> str:
        if isinstance(value, _Members):
            return "{" + ",".join(f"{json.dumps(k)}:{dump(v)}" for k, v in value) + "}"
        if isinstance(value, list):
            return "[" + ",".join(dump(item) for item in value) + "]"
        return value if isinstance(value, _Literal) else json.dumps(value)

    try:
        value = json.loads(
            data.decode("utf-8"),
            object_pairs_hook=_Members,
            parse_float=_Literal,
            parse_int=_Literal,
            parse_constant=_Literal,
        )
        if not isinstance(value, list):  # objects are lists of members here
            return None
        masked = dump(mask(value))
    except (ValueError, RecursionError):
        return None
    return masked.encode("utf-8") if found else data


def printable(text: str) -> str:
    """Escape line breaks and control characters, which could otherwise garble or control the terminal."""
    return "".join(c if c.isprintable() else c.encode("unicode_escape").decode("ascii") for c in text)


def preview(event: Event, width: int = 60) -> str:
    encoding, value = event_payload(event)
    text = printable(value if encoding in ("text", "base64") else json.dumps(value, ensure_ascii=False))
    return text if len(text) <= width else text[: width - 1] + "…"


def iter_selected(events: list[Event], selection: str | None) -> Iterator[Event]:
    """Yield events picked by a selection like ``"0,2-4,7-"`` (0-based, inclusive ranges)."""
    for i in selected_indexes(events, selection):
        yield events[i]


def selected_indexes(events: list[Event], selection: str | None) -> Iterator[int]:
    if not selection:
        yield from range(len(events))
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
        yield from range(start, last + 1)
