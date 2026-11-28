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


def test_topics_lists_topics_with_their_subscriptions(pubsub, capsys):
    from pubsub_replay.cli import main

    _, _, topic_with_subscription = pubsub
    topic, subscription = topic_with_subscription()

    assert main(["topics", "--project", PROJECT, "--match", topic.rsplit("/", 1)[-1]]) == 0

    out = capsys.readouterr().out
    assert f"{topic.rsplit('/', 1)[-1]}  (1 subscription(s))" in out
    assert f"{subscription.rsplit('/', 1)[-1]}  [pull]" in out


def test_tap_records_new_messages_and_removes_its_subscription(tmp_path, pubsub):
    import threading
    import time

    from pubsub_replay.cli import main
    from pubsub_replay.pubsub import TAP_PREFIX

    publisher, subscriber, topic_with_subscription = pubsub
    topic, consumer_sub = topic_with_subscription()
    recording = tmp_path / "tap.jsonl"
    result = {}
    tap = threading.Thread(
        target=lambda: result.setdefault(
            "code", main(["tap", topic, "-o", str(recording), "--max", "2", "--idle-timeout", "20"])
        )
    )
    tap.start()

    def tap_subscriptions():
        return [s for s in publisher.list_topic_subscriptions(request={"topic": topic}) if TAP_PREFIX in s]

    deadline = time.monotonic() + 10
    while not tap_subscriptions():
        assert time.monotonic() < deadline, "tap did not create its subscription"
        time.sleep(0.1)
    for i in range(2):
        publisher.publish(topic, json.dumps({"n": i}).encode()).result()
    tap.join(timeout=30)

    assert result == {"code": 0}
    assert [json.loads(line)["data"] for line in recording.read_text().splitlines()] == [{"n": 0}, {"n": 1}]
    assert tap_subscriptions() == []
    # The existing consumer still gets every message: tapping took nothing from it.
    response = subscriber.pull(request={"subscription": consumer_sub, "max_messages": 10}, timeout=10)
    assert sorted(json.loads(m.message.data)["n"] for m in response.received_messages) == [0, 1]


def test_cleanup_removes_subscriptions_left_by_tap(pubsub):
    from pubsub_replay.cli import main
    from pubsub_replay.pubsub import tap_subscription_name

    publisher, subscriber, topic_with_subscription = pubsub
    topic, consumer_sub = topic_with_subscription()
    leftover = tap_subscription_name(topic)
    subscriber.create_subscription(request={"name": leftover, "topic": topic})

    assert main(["cleanup", "--project", PROJECT, "--yes"]) == 0

    remaining = list(publisher.list_topic_subscriptions(request={"topic": topic}))
    assert remaining == [consumer_sub]


def test_replay_to_a_topic_leaves_out_reserved_attributes(tmp_path, pubsub, capsys):
    from pubsub_replay.cli import main

    _, subscriber, topic_with_subscription = pubsub
    topic, subscription = topic_with_subscription()
    recording = tmp_path / "events.jsonl"
    recording.write_text(
        json.dumps(
            {
                "attributes": {"event": "x", "googclient_schemaname": "projects/p/schemas/s"},
                "encoding": "text",
                "data": "hello",
            }
        )
        + "\n"
    )

    assert main(["replay", str(recording), "--topic", topic]) == 0

    assert "left out reserved attributes: googclient_schemaname" in capsys.readouterr().out
    response = subscriber.pull(request={"subscription": subscription, "max_messages": 1}, timeout=10)
    assert [dict(m.message.attributes) for m in response.received_messages] == [{"event": "x"}]
