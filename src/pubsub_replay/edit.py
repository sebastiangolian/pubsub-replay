"""Changing one value in recorded messages on their way out, instead of editing the file."""

from __future__ import annotations

import copy
import json
from dataclasses import replace
from typing import Any

from .recording import Event, decode_payload, event_payload, load_exact

TEXT_FIELDS = ("message_id", "ordering_key", "publish_time")


def parse_assignment(text: str) -> tuple[str, Any]:
    """Read ``PATH=VALUE``. For ``data`` the value is JSON if it can be read as such; all else is text."""
    path, separator, value = text.partition("=")
    if not separator or not path:
        raise ValueError(f"expected PATH=VALUE, got {text!r}")
    _check_path(path)
    if path.partition(".")[0] != "data":
        return path, value
    try:
        return path, load_exact(value)
    except (ValueError, RecursionError):
        return path, value


def set_value(event: Event, path: str, value: Any) -> Event:
    """Return ``event`` with the value at ``path`` replaced.

    A path is ``data`` or a place inside it such as ``data.items.0.id``, ``attributes.<name>``,
    ``ordering_key``, ``message_id`` or ``publish_time``. The last part may be a new key.
    """
    _check_path(path)
    field, _, rest = path.partition(".")
    if field in TEXT_FIELDS:
        text: dict[str, Any] = {field: _to_text(value)}
        return replace(event, **text)
    if field == "attributes":
        return replace(event, attributes={**event.attributes, rest: _to_text(value)})
    if rest:
        encoding, current = event_payload(event)
        if encoding in ("text", "base64"):
            raise ValueError(f"cannot set {path}: the payload is {encoding}, not JSON")
        value = _set_inside(copy.deepcopy(current), rest.split("."), value, path)
    if event.schema:
        return replace(event, data=event.schema.codec.encode(value))
    return replace(event, data=decode_payload("text" if isinstance(value, str) else "json", value))


def _check_path(path: str) -> None:
    field, _, rest = path.partition(".")
    if field == "attributes" and rest or field in TEXT_FIELDS and "." not in path:
        return
    if field == "data" and (path == "data" or all(rest.split("."))):
        return
    raise ValueError(
        f"cannot set {path!r}: use data, data.<path>, attributes.<name>, {', '.join(TEXT_FIELDS)}"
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
