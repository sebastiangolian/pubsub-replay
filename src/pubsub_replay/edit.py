"""Finding messages by a value in them, and changing one on the way out, instead of editing the file."""

from __future__ import annotations

import json
from collections.abc import Iterable, Mapping
from dataclasses import replace
from typing import Any

from .recording import Event, decode_payload, event_payload, load_exact, selected_indexes

Conditions = Mapping[str, Any] | Iterable[tuple[str, Any]]

TEXT_FIELDS = ("message_id", "ordering_key", "publish_time")


def parse_assignment(text: str) -> tuple[str, Any]:
    """Read ``PATH=VALUE``. For ``data`` the value is JSON if it can be read as such; all else is text."""
    path, value = parse_condition(text)
    if path.partition(".")[0] != "data":
        return path, value
    try:
        return path, load_exact(value)
    except (ValueError, RecursionError):
        return path, value


def parse_condition(text: str) -> tuple[str, str]:
    """Read ``PATH=VALUE`` and leave the value as it is: ``1.10`` may be a number or the text of a version."""
    path, separator, value = text.partition("=")
    if not separator or not path:
        raise ValueError(f"expected PATH=VALUE, got {text!r}")
    _check_path(path)
    return path, value


def set_value(event: Event, path: str, value: Any) -> Event:
    """Return ``event`` with the value at ``path`` replaced.

    A path is ``data`` or a place inside it such as ``data.items.0.id``, ``attributes.<name>``,
    ``ordering_key``, ``message_id`` or ``publish_time``. The last part may be a new key.
    """
    _check_path(path)
    field, _, rest = path.partition(".")
    if field in TEXT_FIELDS:
        text: dict[str, Any] = {field: "" if value is None else _to_text(value)}
        return replace(event, **text)
    if field == "attributes":
        return replace(event, attributes={**event.attributes, rest: _to_text(value)})
    if rest:
        encoding, current = event_payload(event)
        if encoding in ("text", "base64"):
            raise ValueError(f"cannot set {path}: the payload is {encoding}, not JSON")
        value = _set_inside(current, rest.split("."), value, path)
    if event.schema:
        return replace(event, data=event.schema.codec.encode(value))
    return replace(event, data=decode_payload("text" if isinstance(value, str) else "json", value))


def matching_indexes(events: list[Event], select: str | None = None, where: Conditions = ()) -> list[int]:
    """The messages picked by number that also have all the values in ``where``, by their paths."""
    conditions = list(where.items() if isinstance(where, Mapping) else where)
    for path, _ in conditions:
        _check_path(path)
    return [
        i
        for i in selected_indexes(events, select)
        if all(has_value(events[i], path, value) for path, value in conditions)
    ]


def has_value(event: Event, path: str, value: Any) -> bool:
    """Whether the value at ``path``, as in ``set_value``, is ``value``. Text matches what is written so."""
    field, _, rest = path.partition(".")
    actual: Any
    if field in TEXT_FIELDS:
        actual = getattr(event, field)
    elif field == "attributes":
        if rest not in event.attributes:
            return False
        actual = event.attributes[rest]
    else:
        encoding, actual = event_payload(event)
        if rest and encoding in ("text", "base64"):
            return False
        for key in rest.split(".") if rest else []:
            if isinstance(actual, list) and key.isdecimal() and int(key) < len(actual):
                actual = actual[int(key)]
            elif isinstance(actual, dict) and key in actual:
                actual = actual[key]
            else:
                return False
    if _to_text(actual) == _to_text(value):
        return True
    if isinstance(value, str):
        try:
            value = load_exact(value)
        except (ValueError, RecursionError):
            return False
    return _equal(actual, value)


def _equal(a: Any, b: Any) -> bool:
    """Like ``==``, for which 1 is the same as true."""
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(map(_equal, a, b))
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_equal(a[key], b[key]) for key in a)
    return isinstance(a, bool) == isinstance(b, bool) and a == b


def _check_path(path: str) -> None:
    field, _, rest = path.partition(".")
    if field == "attributes" and rest or field in TEXT_FIELDS and "." not in path:
        return
    if field == "data" and (path == "data" or all(rest.split("."))):
        return
    raise ValueError(
        f"cannot use the path {path!r}: use data, data.<path>, attributes.<name>, {', '.join(TEXT_FIELDS)}"
    )


def _to_text(value: Any) -> str:
    return value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)


def _set_inside(root: Any, keys: list[str], value: Any, path: str) -> Any:
    here = root
    for depth, key in enumerate(keys):
        last = depth == len(keys) - 1
        if isinstance(here, list) and key.isdecimal() and int(key) < len(here):
            index: Any = int(key)
        elif isinstance(here, dict) and (last or key in here):
            index = key
        else:
            raise ValueError(f"cannot set {path}: there is no {'.'.join(['data', *keys[: depth + 1]])}")
        if last:
            here[index] = value
        else:
            here = here[index]
    return root
