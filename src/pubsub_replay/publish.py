"""Publishing messages to a topic."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from concurrent.futures import Future, ThreadPoolExecutor

from .connection import client_options
from .recording import Event


class TopicPublisher:
    """Publishes events to a topic, keeping attributes and ordering keys."""

    # Pub/Sub accepts 1000 messages and 10 MB in one request.
    BATCH_MESSAGES = 100
    BATCH_BYTES = 5_000_000
    # One request holds one ordering key, so keys are sent side by side, this many messages at a time.
    WINDOW_MESSAGES = 1000
    REQUESTS_AT_ONCE = 16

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
        """Publish one by one in the order of the plan with a ``delay``, otherwise many messages at a time.

        Without a delay the order holds within an ordering key, and among messages that have none, which is
        more than Pub/Sub promises to keep. Results are reported in the order of the plan.
        """
        for i, event in enumerate(plan):
            if not event.data and not publishable_attributes(event.attributes)[0]:
                raise ValueError(f"message {i + 1} of {len(plan)} has no data and no attributes to publish")
        window = 1 if delay else self.WINDOW_MESSAGES
        with ThreadPoolExecutor(max_workers=self.REQUESTS_AT_ONCE) as pool:
            for start in range(0, len(plan), window):
                if start and delay:
                    sleep(delay)
                message_ids: dict[int, str] = {}
                try:
                    self._send_window(plan, range(start, min(start + window, len(plan))), pool, message_ids)
                finally:  # after a failure, say which messages did get through
                    for i, message_id in sorted(message_ids.items()):
                        dropped = publishable_attributes(plan[i].attributes)[1]
                        note = f" (left out reserved attributes: {', '.join(dropped)})" if dropped else ""
                        report(i, plan[i], f"published as {message_id}{note}")

    def _send_window(
        self, plan: list[Event], window: range, pool: ThreadPoolExecutor, message_ids: dict[int, str]
    ) -> None:
        """Publish the messages of ``window`` and put their ids in ``message_ids`` as they come."""
        lanes: dict[str, list[int]] = {}
        for i in window:
            lanes.setdefault(plan[i].ordering_key, []).append(i)
        stopped = threading.Event()

        def send(lane: list[int]) -> None:
            for batch in self._batches(plan, lane):
                if stopped.is_set():
                    return
                try:
                    message_ids.update(zip(batch, self._publish([plan[i] for i in batch]), strict=True))
                except BaseException:
                    stopped.set()
                    raise

        if len(lanes) == 1:
            send(next(iter(lanes.values())))
            return
        futures: list[Future[None]] = []
        try:
            for lane in lanes.values():
                futures.append(pool.submit(send, lane))
            for future in futures:
                future.result()
        finally:  # after an error or Ctrl+C, requests already under way finish and no other starts
            stopped.set()
            for future in futures:
                future.exception()

    def _batches(self, plan: list[Event], lane: list[int]) -> Iterator[list[int]]:
        """Split a lane of message indexes into requests, without reordering it."""
        batch: list[int] = []
        size = 0
        for i in lane:
            if batch and (len(batch) == self.BATCH_MESSAGES or size + len(plan[i].data) > self.BATCH_BYTES):
                yield batch
                batch, size = [], 0
            batch.append(i)
            size += len(plan[i].data)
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
