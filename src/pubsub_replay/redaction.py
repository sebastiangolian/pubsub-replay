"""Masking values by the name of their key, before a message is written to disk."""

from __future__ import annotations

import json
from collections.abc import Iterable
from typing import Any

REDACTED = "***REDACTED***"


class Keys(frozenset[str]):
    """Names to mask. ``user_email`` also stands for ``userEmail``, ``User-Email`` and so on.

    The same field is spelled differently in protobuf, in its JSON form and in attributes, and a value masked
    needlessly does less harm than one that is missed.
    """

    def __new__(cls, names: Iterable[str]) -> Keys:
        return super().__new__(cls, (_plain(name) for name in names))

    def __init__(self, names: Iterable[str]):
        self.found: set[str] = set()  # those asked for with success so far
        self._same_as: dict[str, set[str]] = {}

    def __contains__(self, name: object) -> bool:
        if not isinstance(name, str) or not super().__contains__(plain := _plain(name)):
            return False
        self.found |= {plain, *self._same_as.get(plain, ())}
        return True

    @staticmethod
    def same(a: str, b: str) -> bool:
        return _plain(a) == _plain(b)

    def with_synonyms(self, pairs: Iterable[tuple[str, str]]) -> Keys:
        """Also take the second name of a pair for the first and the other way round."""
        same_as: dict[str, set[str]] = {}
        for pair in pairs:
            a, b = map(_plain, pair)
            for name, other in ((a, b), (b, a)):
                if frozenset.__contains__(self, name):
                    same_as.setdefault(other, set()).add(name)
        if not same_as:
            return self
        keys = Keys([*self, *same_as])
        keys.found = self.found
        keys._same_as = same_as
        return keys

    def missing(self, names: Iterable[str]) -> list[str]:
        """Which of ``names`` never came up."""
        return [name for name in names if _plain(name) not in self.found]


def _plain(name: str) -> str:
    return name.replace("_", "").replace("-", "").casefold()


def redact_text(text: str, keys: Keys) -> str:
    """Mask ``keys`` in a string that is itself JSON, however many times encoded; return others as is."""
    if not text.lstrip().startswith(("{", "[", '"')):
        return text
    masked = _redact_json(text, keys)
    return text if masked is None else masked


class _Literal(str):
    """A number exactly as it was written."""


class _Members(list):
    """The ``(key, value)`` pairs of a JSON object, repeated keys included."""


def redact_json(data: bytes, keys: Keys) -> bytes | None:
    """Mask ``keys`` anywhere in a JSON object or array and keep everything else as it is written.

    Returns None if ``data`` is not one, nor a string that holds one with something to mask.
    """
    try:
        text = data.decode("utf-8")
    except UnicodeDecodeError:
        return None
    masked = _redact_json(text, keys)
    if masked is None:
        return None
    return data if masked is text else masked.encode("utf-8")


def _redact_json(text: str, keys: Keys) -> str | None:
    """``redact_json`` for text. Returns ``text`` itself if there is nothing to mask."""
    found = False

    def mask(value: Any) -> Any:
        nonlocal found
        if isinstance(value, _Members):
            found = found or any(k in keys for k, _ in value)
            return _Members((k, REDACTED if k in keys else mask(v)) for k, v in value)
        if isinstance(value, list):
            return [mask(item) for item in value]
        if isinstance(value, str) and not isinstance(value, _Literal):
            masked_text = redact_text(value, keys)
            found = found or masked_text != value
            return masked_text
        return value

    def dump(value: Any) -> str:
        if isinstance(value, _Members):
            return "{" + ",".join(f"{json.dumps(k)}:{dump(v)}" for k, v in value) + "}"
        if isinstance(value, list):
            return "[" + ",".join(dump(item) for item in value) + "]"
        return value if isinstance(value, _Literal) else json.dumps(value)

    try:
        value = json.loads(
            text,
            object_pairs_hook=_Members,
            parse_float=_Literal,
            parse_int=_Literal,
            parse_constant=_Literal,
        )
        masked = dump(mask(value))
        if not found and not isinstance(value, list):  # objects are lists of members here
            return None
    except (ValueError, RecursionError):
        return None
    return masked if found else text
