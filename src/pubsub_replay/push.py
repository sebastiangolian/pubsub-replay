"""Delivering events straight to a push endpoint, the way a Pub/Sub push subscription does."""

from __future__ import annotations

import base64
import json
import re
import socket
import urllib.error
import urllib.parse
import urllib.request
import uuid
from collections.abc import Mapping
from dataclasses import replace
from datetime import UTC, datetime
from http.client import HTTPException
from typing import Any

from . import __version__
from .recording import Event, event_payload
from .replay import Answer

DEFAULT_SUBSCRIPTION = "projects/local/subscriptions/pubsub-replay"

# Pub/Sub does not take every 2xx for an ack.
ACK_STATUSES = {200, 201, 202, 204}


def with_message_id(event: Event) -> Event:
    """Give a message written by hand an id. Do it before duplicating, so that the copies share the id."""
    return event if event.message_id else replace(event, message_id=str(uuid.uuid4().int)[:16])


def push_envelope(
    event: Event, subscription: str = DEFAULT_SUBSCRIPTION, delivery_attempt: int | None = None
) -> dict:
    """Build the JSON body Pub/Sub POSTs to a push endpoint.

    Real push requests carry ``messageId``/``publishTime`` in both camelCase and snake_case, so both are set.
    ``deliveryAttempt`` is there only for subscriptions that limit the attempts (a dead letter policy).
    """
    message_id = with_message_id(event).message_id
    publish_time = event.publish_time or datetime.now(UTC).isoformat().replace("+00:00", "Z")
    message = {
        "data": base64.b64encode(event.data).decode("ascii"),
        "attributes": event.attributes,
        "messageId": message_id,
        "message_id": message_id,
        "publishTime": publish_time,
        "publish_time": publish_time,
    }
    if event.ordering_key:
        message["orderingKey"] = event.ordering_key
    envelope: dict[str, Any] = {"message": message, "subscription": subscription}
    if delivery_attempt is not None:
        envelope["deliveryAttempt"] = delivery_attempt
    return envelope


def unwrapped_headers(event: Event, subscription: str = DEFAULT_SUBSCRIPTION) -> dict[str, str]:
    """The headers of an unwrapped push with metadata: the body is the payload, the rest goes here.

    What HTTP cannot carry as a header, such as a value with a line break, is left out.
    """
    message = push_envelope(event)["message"]
    headers = dict(event.attributes)
    headers["x-goog-pubsub-subscription-name"] = subscription
    headers["x-goog-pubsub-message-id"] = message["messageId"]
    headers["x-goog-pubsub-publish-time"] = message["publishTime"]
    if event.ordering_key:
        headers["x-goog-ordering-key"] = event.ordering_key
    return {
        k: v
        for k, v in headers.items()
        if _HEADER_NAME.fullmatch(k) and _is_header_value(v) and k.lower() not in _TRANSPORT_HEADERS
    }


# An attribute with one of these names would break the request itself.
_TRANSPORT_HEADERS = {
    "connection",
    "content-length",
    "expect",
    "host",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
}


def merge_headers(*groups: Mapping[str, str]) -> dict[str, str]:
    """Join headers, whose names ignore case; a later group wins."""
    merged: dict[str, tuple[str, str]] = {}
    for group in groups:
        merged |= {name.lower(): (name, value) for name, value in group.items()}
    return dict(merged.values())


def payload_content_type(event: Event) -> str:
    return "application/json" if event_payload(event, raw=False)[0] == "json" else "application/octet-stream"


_HEADER_NAME = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")


def _is_header_value(text: str) -> bool:
    return all(" " <= c <= "\xff" and c != "\x7f" for c in text)


class _NoRedirects(urllib.request.HTTPRedirectHandler):
    """urllib would turn a redirected POST into a GET without the message."""

    def redirect_request(self, *args, **kwargs):
        return None


def parse_header(text: str) -> tuple[str, str]:
    """Read ``Name: value``, as in curl."""
    name, colon, value = text.partition(":")
    if not colon or not _HEADER_NAME.fullmatch(name) or not _is_header_value(value):
        raise ValueError(f"expected a header like 'Name: value', got {text!r}")
    return name, value.strip()


def _is_local(host: str) -> bool:
    return host == "localhost" or host.endswith(".localhost") or host == "::1" or host.startswith("127.")


class PushSender:
    """POSTs messages to an HTTP endpoint. No answer within ``ack_deadline`` seconds is a nack.

    With ``wrapped=False`` the body is the bare payload, as for a subscription with payload unwrapping.
    """

    def __init__(
        self,
        url: str,
        subscription: str = DEFAULT_SUBSCRIPTION,
        ack_deadline: float = 10.0,
        headers: dict[str, str] | None = None,
        number_attempts: bool = False,
        wrapped: bool = True,
    ):
        parts = urllib.parse.urlsplit(url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise ValueError(f"the push endpoint must be an http:// or https:// URL, got {url!r}")
        if ack_deadline <= 0:
            raise ValueError("the ack deadline must be longer than 0 seconds")
        self.url = url
        self.subscription = subscription
        self.ack_deadline = ack_deadline
        self.headers = headers or {}
        self.number_attempts = number_attempts
        self.wrapped = wrapped
        self._address = (parts.hostname, parts.port or (443 if parts.scheme == "https" else 80))
        # A proxy from the environment is of no use for a consumer on this machine.
        self._proxied = not _is_local(parts.hostname) and self._has_proxy(parts)
        handlers: list[Any] = [_NoRedirects()]
        if not self._proxied:
            handlers.append(urllib.request.ProxyHandler({}))
        self._opener = urllib.request.build_opener(*handlers)

    @staticmethod
    def _has_proxy(parts: urllib.parse.SplitResult) -> bool:
        proxies = urllib.request.getproxies()
        return parts.scheme in proxies and not urllib.request.proxy_bypass(parts.netloc)

    def check(self) -> None:
        """Fail early when nothing listens at the endpoint, instead of a nack for every message."""
        if self._proxied:
            return  # only the proxy may be able to reach it
        try:
            socket.create_connection(self._address, timeout=5).close()
        except OSError as e:
            raise ConnectionError(f"cannot connect to {self.url}: {e}") from e

    def send(self, event: Event, attempt: int = 1) -> Answer:
        headers = {"User-Agent": f"pubsub-replay/{__version__}"}
        if self.wrapped:
            envelope = push_envelope(event, self.subscription, attempt if self.number_attempts else None)
            body = json.dumps(envelope).encode("utf-8")
            headers["Content-Type"] = "application/json"
        else:
            body = event.data
            headers["Content-Type"] = payload_content_type(event)
            headers = merge_headers(headers, unwrapped_headers(event, self.subscription))
        request = urllib.request.Request(
            self.url, data=body, method="POST", headers=merge_headers(headers, self.headers)
        )
        try:
            with self._opener.open(request, timeout=self.ack_deadline) as response:
                status = response.status
        except urllib.error.HTTPError as e:
            status = e.code
            e.close()
        except (OSError, HTTPException) as e:
            reason = getattr(e, "reason", None) or e
            if isinstance(reason, TimeoutError):
                return Answer(False, f"no answer within {self.ack_deadline:g} s")
            return Answer(False, f"connection failed: {reason or type(reason).__name__}")
        return Answer(status in ACK_STATUSES, f"HTTP {status}", status)
