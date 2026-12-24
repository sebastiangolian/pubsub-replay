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
import os
import re
from collections.abc import Callable, Collection, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from decimal import Decimal
from pathlib import Path
from typing import Any

from .redaction import REDACTED, Keys, redact_json, redact_text
from .schemas import CODECS, Schema, redact_binary, redact_schema_json


@dataclass(slots=True)  # a recording can hold hundreds of thousands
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
        try:
            exact = Decimal(literal) == Decimal(repr(number))
        except ArithmeticError:  # an exponent beyond what Decimal takes
            exact = False
        if not exact:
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


def decode_event_payload(event: Event) -> bytes:
    """The payload as it comes back from a recording."""
    encoding, value = event_payload(event)
    return event.schema.codec.encode(value) if event.schema else decode_payload(encoding, value)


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
    if not isinstance(encoding, str):
        raise ValueError('"encoding" must be a string')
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


def check_output(
    path: Path,
    *,
    append: bool = False,
    overwrite: bool = False,
    hint: str = "pass --append or --overwrite, or choose another file",
) -> None:
    """Fail before anything is pulled if ``path`` cannot be written or holds a recording to keep."""
    if path.is_dir():
        raise ValueError(f"{path} is a directory")
    if not path.parent.is_dir():
        raise ValueError(f"directory {path.parent} does not exist")
    if not append and not overwrite and path.exists() and path.stat().st_size:
        raise ValueError(f"{path} already exists: {hint}")


def write_recording(
    path: str | Path,
    events: Iterable[Event],
    *,
    raw: bool = False,
    exact: bool = False,
    append: bool = False,
    written: Callable[[Event], None] = lambda event: None,
) -> int:
    """Write ``events`` as they come. The file is opened with the first one, so a pull that fails or
    finds nothing leaves an existing recording as it was. ``written`` is told about each event in the file.

    ``raw`` stores every payload as base64, ``exact`` only those whose bytes would change otherwise."""
    path = Path(path)
    count = 0
    f = None
    schemas = set()
    try:
        for event in events:
            as_base64 = raw or (exact and decode_event_payload(event) != event.data)
            line = json.dumps(event_to_record(event, raw=as_base64), ensure_ascii=False) + "\n"
            if f is None:
                separator = "\n" if append and _lacks_final_newline(path) else ""
                f = path.open("a" if append else "w", encoding="utf-8")
                f.write(separator)
            if event.schema and not as_base64 and event.schema not in schemas:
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
    if not path.exists() or not path.stat().st_size:
        return False
    with path.open("rb") as f:
        f.seek(-1, os.SEEK_END)
        return f.read(1) != b"\n"


def read_recording(path: str | Path) -> list[Event]:
    path = Path(path)
    schemas: dict[str, Schema] = {}
    events: list[Event | None] = []
    # In a file put together by hand a schema may come after its messages. They wait here for the end.
    waiting: list[tuple[int, int, dict[str, Any]]] = []
    try:
        with path.open(encoding="utf-8") as lines:
            for line_no, line in enumerate(lines, start=1):
                if not line.strip() or line.lstrip().startswith("//"):
                    continue
                with _naming_the_line(path, line_no):
                    record = json.loads(line)
                    if isinstance(record, dict) and "definition" in record:
                        schema = _record_to_schema(record)
                        schemas[schema.name] = schema
                    elif isinstance(record, dict) and str(record.get("schema") or "") not in {"", *schemas}:
                        waiting.append((line_no, len(events), record))
                        events.append(None)
                    else:
                        events.append(record_to_event(record, schemas))
    except UnicodeDecodeError:
        raise ValueError(f"{path} is not a recording: it is not UTF-8 text") from None
    for line_no, index, record in waiting:
        with _naming_the_line(path, line_no):
            events[index] = record_to_event(record, schemas)
    return [event for event in events if event is not None]


@contextmanager
def _naming_the_line(path: Path, line_no: int) -> Iterator[None]:
    try:
        yield
    except ValueError as e:
        raise ValueError(f"{path}:{line_no}: {e}") from e
    except RecursionError:
        raise ValueError(f"{path}:{line_no}: the data is nested too deeply") from None


def redact_event(
    event: Event,
    keys: Collection[str],
    unread: Callable[[Event], None] = lambda event: None,
    json_schema: Callable[[Event], Schema | None] = lambda event: None,
) -> Event:
    """Mask ``keys`` in the attributes and in the payload, if it is JSON or has a schema.

    ``unread`` is told about an event whose payload is neither and so was not looked into. A payload with a
    schema that has no masked form is replaced as a whole. ``json_schema`` finds the schema of a JSON event,
    so that a masked value is one the topic accepts.
    """
    if not keys:
        return event
    names = keys if isinstance(keys, Keys) else Keys(keys)
    attributes = {k: REDACTED if k in names else redact_text(v, names) for k, v in event.attributes.items()}
    event = replace(event, attributes=attributes)
    if event.schema:
        try:
            data = redact_binary(event.schema.codec, event.data, names)
            if event.schema.codec.survives(data):
                return replace(event, data=data)
        except Exception:  # whatever went wrong, the payload must not get out as it is
            pass
        return replace(event, data=REDACTED.encode(), schema=None)
    redacted = redact_json(event.data, names)
    if redacted is None:
        if event.data:
            unread(event)
        return event
    if schema := json_schema(event):
        try:
            redacted = redact_schema_json(schema.codec, event.data, names)
        except Exception:  # it does not fit the schema, so mask it as any other JSON
            pass
    return replace(event, data=redacted)


def printable(text: str) -> str:
    """Escape line breaks and control characters, which could otherwise garble or control the terminal."""
    if text.isprintable():
        return text
    return "".join(c if c.isprintable() else c.encode("unicode_escape").decode("ascii") for c in text)


def preview(event: Event, width: int = 60) -> str:
    encoding, value = event_payload(event)
    text = value if encoding in ("text", "base64") else json.dumps(value, ensure_ascii=False)
    text = printable(text[: width + 1])  # escaping only makes it longer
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
