"""Listing topics, tapping them, and pulling messages."""

from __future__ import annotations

import os
import re
import secrets
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager, suppress
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta

from .connection import client_options
from .recording import Event
from .schemas import Schema

TAP_PREFIX = "pubsub-replay-tap"
STARTED_FORMAT = "%Y%m%d-%H%M%S"  # UTC; a label value may hold only a-z, 0-9, _ and -


@dataclass
class SubscriptionInfo:
    name: str
    kind: str  # pull, push, bigquery or cloud-storage
    detail: str = ""  # push endpoint, BigQuery table or bucket


@dataclass
class TopicInfo:
    name: str
    subscriptions: list[SubscriptionInfo] = field(default_factory=list)


@dataclass
class TapSubscription:
    name: str
    started: datetime | None = None


def short_name(path: str) -> str:
    """``projects/p/topics/orders`` -> ``orders``."""
    return path.rsplit("/", 1)[-1]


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

    with pubsub_v1.PublisherClient(client_options=client_options()) as publisher:
        topics = {
            topic.name: TopicInfo(topic.name)
            for topic in publisher.list_topics(request={"project": f"projects/{project}"})
        }
    subscriber = pubsub_v1.SubscriberClient(client_options=client_options())
    try:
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
def temporary_subscription(topic: str, *, filter: str = "", since: datetime | None = None) -> Iterator[str]:
    """Create a pull subscription on ``topic`` that receives its own copy of every new message.

    ``filter`` is a Pub/Sub filter on attributes. ``since`` also brings back older messages, which works only
    for a topic that retains them.

    The subscription is deleted on exit, even after an error or Ctrl+C. If that fails (e.g. the network
    dropped), Pub/Sub removes it anyway after one day without activity.
    """
    from google.api_core import exceptions
    from google.api_core.retry import Retry
    from google.cloud import pubsub_v1

    subscriber = pubsub_v1.SubscriberClient(client_options=client_options())
    if since:
        _check_retention(topic, since)
    # Messages with an ordering key are then recorded in order. The emulator cannot seek such a subscription.
    ordered = not (since and os.environ.get("PUBSUB_EMULATOR_HOST"))
    name = tap_subscription_name(topic)
    subscriber.create_subscription(
        request={
            "name": name,
            "topic": topic,
            "ack_deadline_seconds": 60,
            "expiration_policy": {"ttl": {"seconds": 24 * 3600}},
            "labels": {"created-by": TAP_PREFIX, "started": f"{datetime.now(UTC):{STARTED_FORMAT}}"},
            "filter": filter,
            "enable_message_ordering": ordered,
        },
        retry=None,  # a mistake in the filter is not going to go away
        timeout=30,
    )
    try:
        if since:
            subscriber.seek(request={"subscription": name, "time": since}, timeout=30)
        yield name
    finally:
        try:
            subscriber.delete_subscription(
                request={"subscription": name}, retry=Retry(timeout=10), timeout=10
            )
        except exceptions.NotFound:
            pass  # somebody was faster, e.g. with ``cleanup``
        except Exception as e:  # report it, but keep the outcome of the recording
            print(
                f"warning: could not delete {name}: {e}; it expires after one day without activity,"
                " or remove it now with `pubsub-replay cleanup`"
            )
        subscriber.close()


def _check_retention(topic: str, since: datetime) -> None:
    from google.cloud import pubsub_v1

    with pubsub_v1.PublisherClient(client_options=client_options()) as publisher:
        retention = publisher.get_topic(request={"topic": topic}, timeout=30).message_retention_duration
    if not retention:
        raise ValueError(
            f"{short_name(topic)} does not retain messages, so --since has nothing to bring back"
            " (see message retention in the topic's settings)"
        )
    # Some seconds have passed since the user asked for e.g. 1d of a topic that retains one day.
    if datetime.now(UTC) - since > retention + timedelta(minutes=1):
        raise ValueError(f"{short_name(topic)} retains messages only for {retention}; choose a later --since")


def list_tap_subscriptions(project: str) -> list[TapSubscription]:
    """The subscriptions of ``tap``: those left behind and those of taps that are running now."""
    from google.cloud import pubsub_v1

    prefix = f"projects/{project}/subscriptions/{TAP_PREFIX}-"
    with pubsub_v1.SubscriberClient(client_options=client_options()) as subscriber:
        return sorted(
            (
                TapSubscription(subscription.name, _started(subscription.labels.get("started", "")))
                for subscription in subscriber.list_subscriptions(request={"project": f"projects/{project}"})
                if subscription.name.startswith(prefix) or subscription.labels.get("created-by") == TAP_PREFIX
            ),
            key=lambda tap: tap.name,
        )


def _started(label: str) -> datetime | None:
    try:
        return datetime.strptime(label, STARTED_FORMAT).replace(tzinfo=UTC)
    except ValueError:
        return None


def delete_subscriptions(names: list[str]) -> None:
    from google.api_core import exceptions
    from google.cloud import pubsub_v1

    with pubsub_v1.SubscriberClient(client_options=client_options()) as subscriber:
        for name in names:
            with suppress(exceptions.NotFound):  # a tap that ended in the meantime
                subscriber.delete_subscription(request={"subscription": name})


def pull_events(
    subscription: str,
    *,
    max_messages: int,
    ack: bool,
    idle_timeout: float | None,
    batch_size: int = 100,
    notify: Callable[[str], None] = lambda text: None,
) -> Iterator[Event]:
    """Pull up to ``max_messages`` messages, stopping after ``idle_timeout`` seconds without any.

    ``idle_timeout=None`` waits for messages until ``max_messages`` or Ctrl+C. Ctrl+C ends the pull
    quietly, so whatever was recorded so far is kept.

    Without ``ack`` the messages stay in the subscription and are redelivered after their ack deadline,
    so a message seen twice in one session (same ``message_id``) is yielded once. In the end they are
    released, so that the subscription's own consumer gets them right away.

    While Pub/Sub does not answer, the pull goes on trying and tells ``notify`` so.
    """
    from google.api_core import exceptions
    from google.cloud import pubsub_v1

    outage = (
        exceptions.ServiceUnavailable,
        exceptions.InternalServerError,
        exceptions.Unknown,
        exceptions.Aborted,
        exceptions.RetryError,
    )

    subscriber = pubsub_v1.SubscriberClient(client_options=client_options())
    seen: set[str] = set()
    held: list[str] = []  # ack ids of messages that go back to the subscription
    last_message_at = time.monotonic()
    reachable = True

    def idle() -> bool:
        return idle_timeout is not None and time.monotonic() - last_message_at >= idle_timeout

    try:
        first = True
        while len(seen) < max_messages and (first or not idle()):
            first = False
            try:
                response = subscriber.pull(
                    request={
                        "subscription": subscription,
                        "max_messages": min(batch_size, max_messages - len(seen)),
                    },
                    timeout=max(1.0, idle_timeout) if idle_timeout is not None else 10.0,
                    retry=None,  # the client would retry in silence
                )
            except exceptions.DeadlineExceeded:
                continue
            except outage as e:
                if reachable:
                    notify(f"Pub/Sub does not answer, still trying: {e}")
                reachable = False
                try:
                    time.sleep(1)
                except KeyboardInterrupt:
                    return
                continue
            except KeyboardInterrupt:
                return
            if not reachable:
                notify("Pub/Sub answers again.")
                reachable = True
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
                    held.append(received.ack_id)  # not recorded, so never acked
                    continue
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
            if not ack:
                held += ack_ids
            elif ack_ids:
                with suppress(
                    exceptions.DeadlineExceeded, *outage
                ):  # then they come again, and are acked as already seen
                    subscriber.acknowledge(
                        request={"subscription": subscription, "ack_ids": ack_ids}, timeout=10
                    )
    finally:
        _release(subscriber, subscription, held)
        subscriber.close()


def _release(subscriber, subscription: str, ack_ids: list[str]) -> None:
    """Make pulled messages available again without waiting for their ack deadline."""
    from google.api_core import exceptions

    for start in range(0, len(ack_ids), 1000):
        request = {
            "subscription": subscription,
            "ack_ids": ack_ids[start : start + 1000],
            "ack_deadline_seconds": 0,
        }
        try:
            subscriber.modify_ack_deadline(request=request, retry=None, timeout=10)
        except exceptions.GoogleAPIError:
            return  # only a courtesy: they come back by themselves once the deadline passes


def fetch_schema(name: str) -> Schema:
    """Download a schema; ``name`` ends with ``@<revision>``."""
    import grpc
    from google.pubsub_v1 import SchemaServiceClient
    from google.pubsub_v1.services.schema_service.transports import SchemaServiceGrpcTransport
    from google.pubsub_v1.types import Schema as PubsubSchema

    if emulator := os.environ.get("PUBSUB_EMULATOR_HOST"):  # unlike the other clients, this one ignores it
        client = SchemaServiceClient(
            transport=SchemaServiceGrpcTransport(channel=grpc.insecure_channel(emulator))
        )
    else:
        client = SchemaServiceClient(client_options=client_options())
    with client:
        schema = client.get_schema(name=name, timeout=30)
    avro = schema.type_ == PubsubSchema.Type.AVRO
    return Schema(name, "avro" if avro else "protobuf", schema.definition)


class SchemaLookup:
    """Finds the schema named in the attributes of a message and downloads each one only once."""

    def __init__(
        self,
        fetch: Callable[[str], Schema] | None = None,
        warn: Callable[[str], None] = lambda text: None,
    ):
        self._fetch = fetch or fetch_schema
        self._warn = warn
        self._schemas: dict[str, Schema | None] = {}

    def for_binary(self, event: Event) -> Schema | None:
        return self._find(event, "BINARY", "are kept as base64")

    def for_json(self, event: Event) -> Schema | None:
        return self._find(event, "JSON", "are redacted without it, so the topic may not accept them back")

    def _find(self, event: Event, encoding: str, otherwise: str) -> Schema | None:
        from google.api_core.exceptions import GoogleAPIError

        if event.attributes.get("googclient_schemaencoding") != encoding:
            return None
        name = event.attributes.get("googclient_schemaname", "")
        if revision := event.attributes.get("googclient_schemarevisionid"):
            name += f"@{revision}"
        if name not in self._schemas:
            self._schemas[name] = None
            try:
                schema = self._fetch(name)
                _ = schema.codec  # fails here, once, if the definition cannot be used
                self._schemas[name] = schema
            except (GoogleAPIError, ValueError) as e:
                self._warn(f"payloads with the schema {name} {otherwise}: {e}")
        return self._schemas[name]


def with_schemas(
    events: Iterable[Event], lookup: SchemaLookup, *, warn: Callable[[str], None] = lambda text: None
) -> Iterator[Event]:
    """Attach its schema to every binary message of a topic with one, so that it is recorded readable.

    A message whose schema cannot be fetched or does not describe all of it stays as it is, with a warning.
    """
    for event in events:
        schema = lookup.for_binary(event)
        try:
            if schema and not schema.codec.survives(event.data):
                raise ValueError("it would not come back the same from JSON")
        except ValueError as e:
            warn(f"message {event.message_id} is kept as base64: {e}")
            schema = None
        yield replace(event, schema=schema) if schema else event
