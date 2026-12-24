"""Publishing messages to a topic."""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator

from .connection import client_options
from .recording import Event


class TopicPublisher:
    """Publishes events to a topic, keeping attributes and ordering keys."""

    # Pub/Sub accepts 1000 messages and 10 MB in one request.
    BATCH_MESSAGES = 100
    BATCH_BYTES = 5_000_000

    def __init__(self, topic: str):
        from google.cloud import pubsub_v1

        self.topic = topic
        self._client = pubsub_v1.PublisherClient(client_options=client_options())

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
