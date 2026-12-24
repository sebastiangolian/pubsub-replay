"""Thin wrappers around the Pub/Sub client: listing topics, tapping them, pulling and publishing.

``google.cloud.pubsub_v1`` is imported lazily so that ``show`` and the tests of the pure logic
work without touching gRPC.
"""

from __future__ import annotations

import os
import re
import secrets
import socket
import time
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime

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


def use_emulator(host: str | None) -> None:
    """Point the Pub/Sub clients at an emulator; they read PUBSUB_EMULATOR_HOST when created."""
    if host:
        os.environ["PUBSUB_EMULATOR_HOST"] = host


def connect(emulator: str | None) -> None:
    """Choose the emulator or Google Cloud and check that it can be used at all.

    The Pub/Sub clients keep retrying when the emulator is down or the credentials have expired, so without
    this check a command would hang for minutes and then fail with a gRPC error.
    """
    use_emulator(emulator)
    if host := os.environ.get("PUBSUB_EMULATOR_HOST"):
        _check_emulator(host)
    else:
        _check_credentials()


def _check_emulator(address: str) -> None:
    host, _, port = address.rpartition(":")
    if not host or "/" in host or not port.isdigit():
        raise ConnectionError(f"the emulator address must be HOST:PORT, got {address!r}")
    try:
        socket.create_connection((host.strip("[]"), int(port)), timeout=3).close()
    except (OSError, OverflowError) as e:
        raise ConnectionError(
            f"no Pub/Sub emulator answers at {address} ({e}); start it, or unset PUBSUB_EMULATOR_HOST"
            " to use Google Cloud"
        ) from e


def _check_credentials() -> None:
    import google.auth
    from google.auth import exceptions
    from google.auth.transport.requests import Request

    login = "run `gcloud auth application-default login`"
    try:
        credentials, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/pubsub"])
        credentials.refresh(Request())
    except exceptions.DefaultCredentialsError:
        raise PermissionError(f"no Google Cloud credentials: {login}, or pass --emulator") from None
    except exceptions.RefreshError as e:
        raise PermissionError(
            f"Google Cloud did not accept your credentials: {login} ({e.args[0]})"
        ) from None
    except exceptions.TransportError as e:
        raise ConnectionError(f"cannot reach Google Cloud: {e}") from None


_api_endpoint: str | None = None


def use_region(region: str | None) -> None:
    """Send the clients created from now on to the regional endpoint of ``region`` (None: the global one).

    Topics whose message storage policy enforces it in transit accept publish and pull only there.
    """
    global _api_endpoint
    _api_endpoint = f"{region}-pubsub.googleapis.com:443" if region else None


def _client_options() -> dict | None:
    return {"api_endpoint": _api_endpoint} if _api_endpoint else None


def required_region(topic: str) -> str | None:
    """The region a topic's storage policy forces publish and pull into, or None if any endpoint works.

    Returns None as well when the topic cannot be read (missing, or no ``pubsub.topics.get`` permission),
    so the command goes on and reports the real error, if any, from the call that needs the topic.
    """
    from google.api_core import exceptions
    from google.cloud import pubsub_v1

    with pubsub_v1.PublisherClient(client_options=_client_options()) as publisher:
        try:
            policy = publisher.get_topic(request={"topic": topic}).message_storage_policy
        except (exceptions.NotFound, exceptions.PermissionDenied):
            return None
    if policy.enforce_in_transit and policy.allowed_persistence_regions:
        return policy.allowed_persistence_regions[0]
    return None


def subscription_topic(subscription: str) -> str | None:
    """The subscription's topic, or None when it cannot be read (``roles/pubsub.subscriber`` cannot)."""
    from google.api_core import exceptions
    from google.cloud import pubsub_v1

    subscriber = pubsub_v1.SubscriberClient(client_options=_client_options())
    try:
        return subscriber.get_subscription(request={"subscription": subscription}).topic
    except (exceptions.NotFound, exceptions.PermissionDenied):
        return None
    finally:
        subscriber.close()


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

    with pubsub_v1.PublisherClient(client_options=_client_options()) as publisher:
        topics = {
            topic.name: TopicInfo(topic.name)
            for topic in publisher.list_topics(request={"project": f"projects/{project}"})
        }
    subscriber = pubsub_v1.SubscriberClient(client_options=_client_options())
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
    from google.cloud import pubsub_v1

    subscriber = pubsub_v1.SubscriberClient(client_options=_client_options())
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
            subscriber.delete_subscription(request={"subscription": name})
        except Exception as e:  # report it, but keep the outcome of the recording
            print(
                f"warning: could not delete {name}: {e}; it expires after one day without activity,"
                " or remove it now with `pubsub-replay cleanup`"
            )
        subscriber.close()


def _check_retention(topic: str, since: datetime) -> None:
    from google.cloud import pubsub_v1

    with pubsub_v1.PublisherClient(client_options=_client_options()) as publisher:
        retention = publisher.get_topic(request={"topic": topic}, timeout=30).message_retention_duration
    if not retention:
        raise ValueError(
            f"{short_name(topic)} does not retain messages, so --since has nothing to bring back"
            " (see message retention in the topic's settings)"
        )
    if datetime.now(UTC) - since > retention:
        raise ValueError(f"{short_name(topic)} retains messages only for {retention}; choose a later --since")


def list_tap_subscriptions(project: str) -> list[TapSubscription]:
    """The subscriptions of ``tap``: those left behind and those of taps that are running now."""
    from google.cloud import pubsub_v1

    prefix = f"projects/{project}/subscriptions/{TAP_PREFIX}-"
    with pubsub_v1.SubscriberClient(client_options=_client_options()) as subscriber:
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
    from google.cloud import pubsub_v1

    with pubsub_v1.SubscriberClient(client_options=_client_options()) as subscriber:
        for name in names:
            subscriber.delete_subscription(request={"subscription": name})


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
    so a message seen twice in one session (same ``message_id``) is yielded once. In the end they are
    released, so that the subscription's own consumer gets them right away.
    """
    from google.api_core import exceptions
    from google.cloud import pubsub_v1

    subscriber = pubsub_v1.SubscriberClient(client_options=_client_options())
    seen: set[str] = set()
    held: list[str] = []  # ack ids of messages that go back to the subscription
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
                subscriber.acknowledge(request={"subscription": subscription, "ack_ids": ack_ids})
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
            subscriber.modify_ack_deadline(request=request, timeout=10)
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
        client = SchemaServiceClient(client_options=_client_options())
    with client:
        schema = client.get_schema(name=name, timeout=30)
    avro = schema.type_ == PubsubSchema.Type.AVRO
    return Schema(name, "avro" if avro else "protobuf", schema.definition)


def with_schemas(
    events: Iterable[Event],
    *,
    fetch: Callable[[str], Schema] | None = None,
    warn: Callable[[str], None] = lambda text: None,
) -> Iterator[Event]:
    """Attach its schema to every binary message of a topic with one, so that it is recorded readable.

    A message whose schema cannot be fetched or does not describe all of it stays as it is, with a warning.
    """
    from google.api_core.exceptions import GoogleAPIError

    schemas: dict[str, Schema | None] = {}
    for event in events:
        if event.attributes.get("googclient_schemaencoding") != "BINARY":
            yield event
            continue
        name = event.attributes.get("googclient_schemaname", "")
        if revision := event.attributes.get("googclient_schemarevisionid"):
            name += f"@{revision}"
        if name not in schemas:
            try:
                schemas[name] = (fetch or fetch_schema)(name)
                _ = schemas[name].codec
            except (GoogleAPIError, ValueError) as e:
                schemas[name] = None
                warn(f"payloads with the schema {name} are kept as base64: {e}")
        schema = schemas[name]
        try:
            if schema and not schema.codec.survives(event.data):
                raise ValueError("it has fields that the schema does not know")
        except ValueError as e:
            warn(f"message {event.message_id} is kept as base64: {e}")
            schema = None
        yield replace(event, schema=schema)


class TopicPublisher:
    """Publishes events to a topic, keeping attributes and ordering keys."""

    # Pub/Sub accepts 1000 messages and 10 MB in one request.
    BATCH_MESSAGES = 100
    BATCH_BYTES = 5_000_000

    def __init__(self, topic: str):
        from google.cloud import pubsub_v1

        self.topic = topic
        self._client = pubsub_v1.PublisherClient(client_options=_client_options())

    def send_all(
        self,
        plan: list[Event],
        *,
        delay: float = 0.0,
        report: Callable[[int, Event, str], None] = lambda i, event, result: None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        """Publish in order: one by one with a ``delay``, otherwise many messages per request."""
        for i, event in enumerate(plan):
            if not event.data and not publishable_attributes(event.attributes)[0]:
                raise ValueError(f"message {i + 1} of {len(plan)} has no data and no attributes to publish")
        sent = 0
        for batch in self._batches(plan, 1 if delay else self.BATCH_MESSAGES):
            if sent and delay:
                sleep(delay)
            for event, message_id in zip(batch, self._publish(batch), strict=True):
                dropped = publishable_attributes(event.attributes)[1]
                note = f" (left out reserved attributes: {', '.join(dropped)})" if dropped else ""
                report(sent, event, f"published as {message_id}{note}")
                sent += 1

    def _batches(self, plan: list[Event], max_messages: int) -> Iterator[list[Event]]:
        """Split ``plan`` without reordering it; one request may only hold one ordering key."""
        batch: list[Event] = []
        size = 0
        for event in plan:
            if batch and (
                len(batch) == max_messages
                or event.ordering_key != batch[0].ordering_key
                or size + len(event.data) > self.BATCH_BYTES
            ):
                yield batch
                batch, size = [], 0
            batch.append(event)
            size += len(event.data)
        if batch:
            yield batch

    def _publish(self, batch: list[Event]) -> list[str]:
        from google.api_core import exceptions
        from google.api_core.retry import Retry, if_exception_type
        from google.pubsub_v1 import PublisherClient, PubsubMessage

        messages = [
            PubsubMessage(
                data=event.data,
                attributes=publishable_attributes(event.attributes)[0],
                ordering_key=event.ordering_key,
            )
            for event in batch
        ]
        # The generated method, because pubsub_v1's own ``publish`` takes attributes as keyword arguments
        # and so cannot send one named "topic" or "timeout".
        response = PublisherClient.publish(
            self._client,
            topic=self.topic,
            messages=messages,
            retry=Retry(if_exception_type(exceptions.ServiceUnavailable, exceptions.Aborted), timeout=30),
            timeout=30,
        )
        return list(response.message_ids)


def publishable_attributes(attributes: dict[str, str]) -> tuple[dict[str, str], list[str]]:
    """Split off the attributes Pub/Sub rejects on publish: keys starting with ``goog``.

    Messages from topics with a schema carry ``googclient_schemaname`` and similar, added by Pub/Sub itself.
    """
    kept = {k: v for k, v in attributes.items() if not k.startswith("goog")}
    return kept, sorted(k for k in attributes if k.startswith("goog"))
