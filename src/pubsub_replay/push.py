"""Delivering events straight to a push endpoint, the way a Pub/Sub push subscription does."""

from __future__ import annotations

import base64
import json
import urllib.error
import urllib.request
import uuid
from datetime import UTC, datetime

from .recording import Event

DEFAULT_SUBSCRIPTION = "projects/local/subscriptions/pubsub-replay"


def push_envelope(event: Event, subscription: str = DEFAULT_SUBSCRIPTION) -> dict:
    """Build the JSON body Pub/Sub POSTs to a push endpoint (unwrapped payloads are not supported).

    Real push requests carry ``messageId``/``publishTime`` in both camelCase and snake_case, so both are set.
    A fresh message id is used when the event has none, e.g. for a message written by hand.
    """
    message_id = event.message_id or str(uuid.uuid4().int)[:16]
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
    return {"message": message, "subscription": subscription}


class PushSender:
    """POSTs push envelopes to an HTTP endpoint and reports the status code.

    Like Pub/Sub, any 2xx counts as an ack; everything else as a nack.
    """

    def __init__(self, url: str, subscription: str = DEFAULT_SUBSCRIPTION, timeout: float = 30.0):
        self.url = url
        self.subscription = subscription
        self.timeout = timeout

    def send(self, event: Event) -> str:
        body = json.dumps(push_envelope(event, self.subscription)).encode("utf-8")
        request = urllib.request.Request(
            self.url, data=body, method="POST", headers={"Content-Type": "application/json"}
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                status = response.status
        except urllib.error.HTTPError as e:
            status = e.code
        outcome = "ack" if 200 <= status < 300 else "nack"
        return f"HTTP {status} ({outcome})"
