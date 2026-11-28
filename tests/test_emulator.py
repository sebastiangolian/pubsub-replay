"""End-to-end round trip against a real Pub/Sub emulator; skipped unless PUBSUB_EMULATOR_HOST is set.

Start one with `make emulator` (Docker) and run `make test-emulator`.
"""

import json
import os
import uuid

import pytest

pytestmark = [
    pytest.mark.emulator,
    pytest.mark.skipif(not os.environ.get("PUBSUB_EMULATOR_HOST"), reason="PUBSUB_EMULATOR_HOST is not set"),
]

PROJECT = "pubsub-replay-test"


@pytest.fixture
def pubsub():
    from google.cloud import pubsub_v1

    publisher = pubsub_v1.PublisherClient(
        publisher_options=pubsub_v1.types.PublisherOptions(enable_message_ordering=True)
    )
    subscriber = pubsub_v1.SubscriberClient()
    created = []

    def topic_with_subscription():
        name = uuid.uuid4().hex[:8]
        topic = publisher.topic_path(PROJECT, f"topic-{name}")
        subscription = subscriber.subscription_path(PROJECT, f"sub-{name}")
        publisher.create_topic(request={"name": topic})
        subscriber.create_subscription(
            request={"name": subscription, "topic": topic, "enable_message_ordering": True}
        )
        created.append((topic, subscription))
        return topic, subscription

    yield publisher, subscriber, topic_with_subscription
    for topic, subscription in created:
        subscriber.delete_subscription(request={"subscription": subscription})
        publisher.delete_topic(request={"topic": topic})
    subscriber.close()


def test_record_then_replay_into_another_topic(tmp_path, pubsub):
    from pubsub_replay.cli import main

    publisher, subscriber, topic_with_subscription = pubsub
    source_topic, source_sub = topic_with_subscription()
    target_topic, target_sub = topic_with_subscription()
    for i in range(3):
        publisher.publish(
            source_topic, json.dumps({"n": i, "email": "a@b.pl"}).encode(), ordering_key="k", kind="test"
        ).result()

    recording = tmp_path / "events.jsonl"
    assert (
        main(
            ["record", source_sub, "-o", str(recording), "--ack", "--idle-timeout", "3", "--redact", "email"]
        )
        == 0
    )
    records = [json.loads(line) for line in recording.read_text().splitlines()]
    assert [r["data"] for r in records] == [{"n": i, "email": "***REDACTED***"} for i in range(3)]
    assert {r["ordering_key"] for r in records} == {"k"}

    assert main(["replay", str(recording), "--topic", target_topic, "--duplicate", "2"]) == 0

    response = subscriber.pull(request={"subscription": target_sub, "max_messages": 10}, timeout=10)
    received = [
        (json.loads(m.message.data)["n"], dict(m.message.attributes)) for m in response.received_messages
    ]
    assert sorted(n for n, _ in received) == [0, 0, 1, 1, 2, 2]
    assert all(attrs == {"kind": "test"} for _, attrs in received)
