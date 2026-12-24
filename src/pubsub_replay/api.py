"""Replaying from Python, for the integration tests of a consumer."""

from __future__ import annotations

import inspect
from collections.abc import Mapping
from pathlib import Path
from typing import Any, Protocol

from .edit import set_value
from .push import (
    ACK_STATUSES,
    DEFAULT_SUBSCRIPTION,
    PushSender,
    push_envelope,
    unwrapped_headers,
    with_message_id,
)
from .recording import Event, iter_selected, read_recording
from .replay import Answer, Delivery, RetryPolicy, Sender, build_plan, deliver


class HttpClient(Protocol):
    """What Starlette's, FastAPI's and Flask's test clients have in common."""

    def post(self, path: str, **options: Any) -> Any: ...


class ClientSender:
    """Delivers through a test client, so no server has to run."""

    def __init__(
        self,
        client: HttpClient,
        path: str,
        *,
        subscription: str = DEFAULT_SUBSCRIPTION,
        headers: Mapping[str, str] | None = None,
        number_attempts: bool = False,
        wrapped: bool = True,
    ):
        self.client = client
        self.path = path
        self.subscription = subscription
        self.headers = dict(headers or {})
        self.number_attempts = number_attempts
        self.wrapped = wrapped
        # Raw bytes are ``content`` for httpx, which Starlette builds on, and ``data`` for Flask.
        self._body = "content" if "content" in inspect.signature(client.post).parameters else "data"

    def send(self, event: Event, attempt: int) -> Answer:
        if self.wrapped:
            envelope = push_envelope(event, self.subscription, attempt if self.number_attempts else None)
            response = self.client.post(self.path, json=envelope, headers=self.headers)
        else:
            headers = unwrapped_headers(event, self.subscription) | self.headers
            response = self.client.post(self.path, headers=headers, **{self._body: event.data})
        return Answer(
            response.status_code in ACK_STATUSES, f"HTTP {response.status_code}", response.status_code
        )


def replay_events(
    recording: str | Path | list[Event],
    target: str | HttpClient,
    path: str = "/",
    *,
    select: str | None = None,
    set: Mapping[str, Any] | None = None,
    duplicate: int = 1,
    shuffle: bool = False,
    seed: int | None = None,
    concurrency: int = 1,
    attempts: int = 1,
    min_backoff: float = 0.0,
    max_backoff: float = 60.0,
    ack_deadline: float = 10.0,
    subscription: str = DEFAULT_SUBSCRIPTION,
    headers: Mapping[str, str] | None = None,
    wrapped: bool = True,
) -> list[Delivery]:
    """Deliver a recording to a push endpoint and return the last delivery of each message, in order.

    ``target`` is a URL, or the test client of a FastAPI, Starlette or Flask app together with the ``path`` of
    the endpoint. The other options are those of ``pubsub-replay replay``, except that a retry does not wait
    unless ``min_backoff`` says so, and ``ack_deadline`` applies only to a URL.

        assert all(delivery.acked for delivery in replay_events("events.jsonl", client, "/push", duplicate=2))
    """
    events = recording if isinstance(recording, list) else read_recording(Path(recording))
    plan = prepare(events, select=select, set=set, duplicate=duplicate, shuffle=shuffle, seed=seed, push=True)
    common: dict[str, Any] = {
        "subscription": subscription,
        "headers": headers,
        "number_attempts": attempts > 1,
        "wrapped": wrapped,
    }
    sender: Sender
    if isinstance(target, str):
        sender = PushSender(target, ack_deadline=ack_deadline, **common)
        sender.check()
    else:
        sender = ClientSender(target, path, **common)
    retry = RetryPolicy(attempts, min_backoff, max(min_backoff, max_backoff))
    return deliver(plan, sender, retry=retry, concurrency=concurrency)


def prepare(
    events: list[Event],
    *,
    select: str | None = None,
    set: Mapping[str, Any] | None = None,
    duplicate: int = 1,
    shuffle: bool = False,
    seed: int | None = None,
    push: bool = False,
) -> list[Event]:
    """Select, change and repeat events: the part of a replay that comes before sending."""
    chosen = []
    for event in iter_selected(events, select):
        for path, value in (set or {}).items():
            event = set_value(event, path, value)
        # For push, ids are given before duplicating, so that the copies share one.
        chosen.append(with_message_id(event) if push else event)
    return build_plan(chosen, duplicate=duplicate, shuffle=shuffle, seed=seed)
