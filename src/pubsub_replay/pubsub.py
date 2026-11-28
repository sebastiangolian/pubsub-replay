"""Thin wrappers around the Pub/Sub client: listing topics, tapping them, pulling and publishing.

``google.cloud.pubsub_v1`` is imported lazily so that ``show`` and the tests of the pure logic
work without touching gRPC.
"""

from __future__ import annotations

import os
import re
import secrets
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field

from .recording import Event

TAP_PREFIX = "pubsub-replay-tap"


@dataclass
class SubscriptionInfo:
    name: str
    kind: str  # pull, push, bigquery or cloud-storage
    detail: str = ""  # push endpoint, BigQuery table or bucket


@dataclass
class TopicInfo:
    name: str
    subscriptions: list[SubscriptionInfo] = field(default_factory=list)


def short_name(path: str) -> str:
    """``projects/p/topics/orders`` -> ``orders``."""
    return path.rsplit("/", 1)[-1]


def use_emulator(host: str | None) -> None:
    """Point the Pub/Sub clients at an emulator; they read PUBSUB_EMULATOR_HOST when created."""
    if host:
        os.environ["PUBSUB_EMULATOR_HOST"] = host


def _timestamp(publish_time) -> str:
    if not publish_time:
        return ""
    return publish_time.isoformat().replace("+00:00", "Z")


def _subscription_info(subscription) -> SubscriptionInfo:
    if subscription.push_config.push_endpoint:
        return SubscriptionInfo(subscription.name, "push", subscription.push_config.push_endpoint)
    if subscription.bigquery_config.table:
        return SubscriptionInfo(subscription.name, "bigquery", subscription.bigquery_config.table)
    if subscription.cloud_storage_config.bucket:
        return SubscriptionInfo(subscription.name, "cloud-storage", subscription.cloud_storage_config.bucket)
    return SubscriptionInfo(subscription.name, "pull")


def list_topics(project: str) -> list[TopicInfo]:
    """All topics of ``project`` with their subscriptions, sorted by name (two paginated API calls)."""
    from google.cloud import pubsub_v1

    publisher = pubsub_v1.PublisherClient()
    subscriber = pubsub_v1.SubscriberClient()
    try:
        topics = {
            topic.name: TopicInfo(topic.name)
            for topic in publisher.list_topics(request={"project": f"projects/{project}"})
        }
        for subscription in subscriber.list_subscriptions(request={"project": f"projects/{project}"}):
            if subscription.topic in topics:  # skips subscriptions whose topic was deleted
                topics[subscription.topic].subscriptions.append(_subscription_info(subscription))
    finally:
        subscriber.close()
    for topic in topics.values():
        topic.subscriptions.sort(key=lambda s: s.name)
    return sorted(topics.values(), key=lambda t: t.name)


def tap_subscription_name(topic: str) -> str:
    """A unique, valid subscription path in the topic's project.

    For example ``projects/p/subscriptions/pubsub-replay-tap-orders-1a2b3c``.
    """
    project = topic.split("/")[1]
    label = re.sub(r"[^A-Za-z0-9._~+%-]", "-", short_name(topic))[:200]
    return f"projects/{project}/subscriptions/{TAP_PREFIX}-{label}-{secrets.token_hex(3)}"


@contextmanager
def temporary_subscription(topic: str) -> Iterator[str]:
    """Create a pull subscription on ``topic`` that receives its own copy of every new message.

    The subscription is deleted on exit, even after an error or Ctrl+C. If that fails (e.g. the network
    dropped), Pub/Sub removes it anyway after one day without activity.
    """
    from google.cloud import pubsub_v1

    subscriber = pubsub_v1.SubscriberClient()
    name = tap_subscription_name(topic)
    subscriber.create_subscription(
        request={
            "name": name,
            "topic": topic,
            "ack_deadline_seconds": 60,
            "expiration_policy": {"ttl": {"seconds": 24 * 3600}},
            "labels": {"created-by": TAP_PREFIX},
        }
    )
    try:
        yield name
    finally:
        try:
            subscriber.delete_subscription(request={"subscription": name})
        except Exception as e:  # report it, but keep the outcome of the recording
            print(f"warning: could not delete {name}: {e}; it expires after one day without activity")
        subscriber.close()


def pull_events(
    subscription: str,
    *,
    max_messages: int,
    ack: bool,
    idle_timeout: float | None,
    batch_size: int = 100,
) -> Iterator[Event]:
    """Pull up to ``max_messages`` messages, stopping after ``idle_timeout`` seconds without any.

    ``idle_timeout=None`` waits for messages until ``max_messages`` or Ctrl+C. Ctrl+C ends the pull
    quietly, so whatever was recorded so far is kept.

    Without ``ack`` the messages stay in the subscription and are redelivered after their ack deadline,
    so a message seen twice in one session (same ``message_id``) is yielded once.
    """
    from google.api_core import exceptions
    from google.cloud import pubsub_v1

    subscriber = pubsub_v1.SubscriberClient()
    seen: set[str] = set()
    last_message_at = time.monotonic()

    def idle() -> bool:
        return idle_timeout is not None and time.monotonic() - last_message_at >= idle_timeout

    try:
        while len(seen) < max_messages and not idle():
            try:
                response = subscriber.pull(
                    request={
                        "subscription": subscription,
                        "max_messages": min(batch_size, max_messages - len(seen)),
                    },
                    timeout=max(1.0, idle_timeout) if idle_timeout is not None else 10.0,
                )
            except exceptions.DeadlineExceeded:
                continue
            except KeyboardInterrupt:
                return
            if not response.received_messages:
                try:
                    time.sleep(0.2)
                except KeyboardInterrupt:
                    return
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
