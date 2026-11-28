"""Thin wrappers around the Pub/Sub client: pulling messages and publishing them.

``google.cloud.pubsub_v1`` is imported lazily so that ``show`` and the tests of the pure logic
work without touching gRPC.
"""

from __future__ import annotations

import os
import time
from collections.abc import Iterator

from .recording import Event


def use_emulator(host: str | None) -> None:
    """Point the Pub/Sub clients at an emulator; they read PUBSUB_EMULATOR_HOST when created."""
    if host:
        os.environ["PUBSUB_EMULATOR_HOST"] = host


def _timestamp(publish_time) -> str:
    if not publish_time:
        return ""
    return publish_time.isoformat().replace("+00:00", "Z")


def pull_events(
    subscription: str,
    *,
    max_messages: int,
    ack: bool,
    idle_timeout: float,
    batch_size: int = 100,
) -> Iterator[Event]:
    """Pull up to ``max_messages`` messages, stopping after ``idle_timeout`` seconds without any.

    Without ``ack`` the messages stay in the subscription and are redelivered after their ack deadline,
    so a message seen twice in one session (same ``message_id``) is yielded once.
    """
    from google.api_core import exceptions
    from google.cloud import pubsub_v1

    subscriber = pubsub_v1.SubscriberClient()
    seen: set[str] = set()
    last_message_at = time.monotonic()
    try:
        while len(seen) < max_messages and time.monotonic() - last_message_at < idle_timeout:
            try:
                response = subscriber.pull(
                    request={
                        "subscription": subscription,
                        "max_messages": min(batch_size, max_messages - len(seen)),
                    },
                    timeout=max(1.0, idle_timeout),
                )
            except exceptions.DeadlineExceeded:
                continue
            if not response.received_messages:
                time.sleep(0.2)
                continue
            ack_ids = []
            for received in response.received_messages:
                message = received.message
                if message.message_id in seen:
                    ack_ids.append(received.ack_id)  # a redelivery of something already recorded
                    continue
                if len(seen) >= max_messages:
                    continue  # not recorded, so never acked: it stays in the subscription
                ack_ids.append(received.ack_id)
                seen.add(message.message_id)
                last_message_at = time.monotonic()
                yield Event(
                    data=bytes(message.data),
                    attributes=dict(message.attributes),
                    ordering_key=message.ordering_key,
                    message_id=message.message_id,
                    publish_time=_timestamp(message.publish_time),
                )
            if ack and ack_ids:
                subscriber.acknowledge(request={"subscription": subscription, "ack_ids": ack_ids})
    finally:
        subscriber.close()


class TopicPublisher:
    """Publishes events to a topic, keeping attributes and ordering keys."""

    def __init__(self, topic: str):
        from google.cloud import pubsub_v1

        self.topic = topic
        self._client = pubsub_v1.PublisherClient(
            publisher_options=pubsub_v1.types.PublisherOptions(enable_message_ordering=True)
        )

    def send(self, event: Event) -> str:
        future = self._client.publish(
            self.topic, event.data, ordering_key=event.ordering_key, **event.attributes
        )
        return f"published as {future.result(timeout=30)}"
