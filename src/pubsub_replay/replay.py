"""Turning a recording into a sequence of deliveries: selection, duplicates, shuffling and pacing."""

from __future__ import annotations

import random
import time
from collections.abc import Callable
from typing import Protocol

from .recording import Event


class Sender(Protocol):
    def send(self, event: Event) -> str: ...


def build_plan(
    events: list[Event], *, duplicate: int = 1, shuffle: bool = False, seed: int | None = None
) -> list[Event]:
    """Repeat each event ``duplicate`` times (back to back, like a redelivery) and optionally shuffle."""
    if duplicate < 1:
        raise ValueError("duplicate must be at least 1")
    plan = [event for event in events for _ in range(duplicate)]
    if shuffle:
        random.Random(seed).shuffle(plan)
    return plan


def run_plan(
    plan: list[Event],
    sender: Sender,
    *,
    delay: float = 0.0,
    report: Callable[[int, Event, str], None] = lambda i, event, result: None,
    sleep: Callable[[float], None] = time.sleep,
) -> None:
    for i, event in enumerate(plan):
        if i and delay:
            sleep(delay)
        report(i, event, sender.send(event))
