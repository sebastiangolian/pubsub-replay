"""End-to-end round trip against a real Pub/Sub emulator; skipped unless PUBSUB_EMULATOR_HOST is set.

`make test-emulator` starts one in Docker and runs them.
"""

import json
import os
import signal
import subprocess
import sys
import time
import uuid
from datetime import UTC, datetime
from pathlib import Path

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

    out = capsys.readouterr().out
    assert f"Publishing 1 message(s) to {topic} on the emulator at" in out
    assert "left out reserved attributes: googclient_schemaname" in out
    response = subscriber.pull(request={"subscription": subscription, "max_messages": 1}, timeout=10)
    assert [dict(m.message.attributes) for m in response.received_messages] == [{"event": "x"}]


def schema_topic(pubsub, definition, encoding):
    """A topic with an Avro schema (the emulator does not support protobuf ones) and its subscription."""
    import grpc
    from google.pubsub_v1 import SchemaServiceClient
    from google.pubsub_v1.services.schema_service.transports import SchemaServiceGrpcTransport

    publisher, subscriber, _ = pubsub
    channel = grpc.insecure_channel(os.environ["PUBSUB_EMULATOR_HOST"])
    schemas = SchemaServiceClient(transport=SchemaServiceGrpcTransport(channel=channel))
    name = f"schema-{uuid.uuid4().hex[:8]}"
    schema = schemas.create_schema(
        parent=f"projects/{PROJECT}",
        schema_id=name,
        schema={"name": f"projects/{PROJECT}/schemas/{name}", "type_": "AVRO", "definition": definition},
    )
    topic, subscription = f"projects/{PROJECT}/topics/{name}", f"projects/{PROJECT}/subscriptions/{name}"
    publisher.create_topic(
        request={"name": topic, "schema_settings": {"schema": schema.name, "encoding": encoding}}
    )
    subscriber.create_subscription(request={"name": subscription, "topic": topic})
    return topic, subscription


def test_record_decodes_a_topic_with_an_avro_schema(tmp_path, pubsub, capsys):
    from pubsub_replay.cli import main
    from pubsub_replay.recording import read_recording

    definition = json.dumps(
        {"type": "record", "name": "Login", "fields": [{"name": "email", "type": "string"}]}
    )
    topic, subscription = schema_topic(pubsub, definition, "BINARY")
    pubsub[0].publish(topic, b"\x0ca@b.pl").result()
    recording = tmp_path / "events.jsonl"

    assert main(["record", subscription, "-o", str(recording), "--ack", "--idle-timeout", "2"]) == 0

    records = [json.loads(line) for line in recording.read_text().splitlines()]
    assert json.loads(records[0]["definition"]) == json.loads(definition)
    assert (records[1]["encoding"], records[1]["data"]) == ("avro", {"email": "a@b.pl"})
    assert [event.data for event in read_recording(recording)] == [b"\x0ca@b.pl"]

    # The topic checks what is published against the schema, so this also proves the bytes are right.
    assert main(["replay", str(recording), "--topic", topic]) == 0
    assert "published as" in capsys.readouterr().out


def test_redacted_json_goes_back_to_a_topic_with_a_schema(tmp_path, pubsub, capsys):
    from pubsub_replay.cli import main

    fields = [{"name": "email", "type": ["null", "string"]}, {"name": "age", "type": "long"}]
    definition = json.dumps({"type": "record", "name": "Login", "fields": fields})
    topic, subscription = schema_topic(pubsub, definition, "JSON")
    pubsub[0].publish(topic, b'{"email": {"string": "a@b.pl"}, "age": 30}').result()
    recording = str(tmp_path / "events.jsonl")
    options = ["--ack", "--idle-timeout", "2", "--redact", "email", "--redact", "age"]

    assert main(["record", subscription, "-o", recording, *options]) == 0
    assert main(["replay", recording, "--topic", topic]) == 0

    assert "published as" in capsys.readouterr().out
    [record] = [json.loads(line) for line in Path(recording).read_text().splitlines()]
    assert record["data"] == {"email": {"string": "***REDACTED***"}, "age": 0}


def tap_process(topic, recording, *options):
    command = [sys.executable, "-m", "pubsub_replay", "tap", topic, "-o", str(recording), *options]
    # A shell makes its background jobs ignore SIGINT, and so would the tap if the tests run as one.
    signal.signal(signal.SIGINT, signal.default_int_handler)
    process = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    assert "Tapping" in process.stdout.readline()
    return process


def test_tap_with_a_filter_records_only_what_matches_and_in_order(tmp_path, pubsub):
    publisher, _, topic_with_subscription = pubsub
    topic, _ = topic_with_subscription()
    recording = tmp_path / "tap.jsonl"

    process = tap_process(topic, recording, "--filter", 'attributes.event = "a"', "--max", "5")
    for i in range(10):
        event = "a" if i % 2 else "b"
        publisher.publish(topic, str(i).encode(), ordering_key="k", event=event).result()
    process.communicate(timeout=20)

    assert [json.loads(line)["data"] for line in recording.read_text().splitlines()] == [
        "1",
        "3",
        "5",
        "7",
        "9",
    ]


def test_tap_with_a_wrong_filter_fails_at_once(tmp_path, pubsub, capsys):
    from pubsub_replay.cli import main

    _, _, topic_with_subscription = pubsub
    topic, _ = topic_with_subscription()

    assert main(["tap", topic, "-o", str(tmp_path / "x.jsonl"), "--filter", "attributes.event == 1"]) == 1
    assert "error:" in capsys.readouterr().err


@pytest.mark.parametrize("stop", [signal.SIGINT, signal.SIGTERM, signal.SIGHUP])
def test_tap_that_is_stopped_keeps_the_recording_and_removes_its_subscription(tmp_path, pubsub, stop):
    publisher, _, topic_with_subscription = pubsub
    topic, consumer_sub = topic_with_subscription()
    recording = tmp_path / "tap.jsonl"

    process = tap_process(topic, recording)
    publisher.publish(topic, b"hello").result()
    assert "hello" in process.stdout.readline()
    process.send_signal(stop)
    output, _ = process.communicate(timeout=20)

    assert process.returncode == 0
    assert "Recorded 1 message(s)" in output
    assert json.loads(recording.read_text())["data"] == "hello"
    assert list(publisher.list_topic_subscriptions(request={"topic": topic})) == [consumer_sub]


def test_tap_since_brings_back_older_messages_of_a_topic_that_retains_them(tmp_path, pubsub, capsys):
    from pubsub_replay.cli import main

    publisher, _, topic_with_subscription = pubsub
    plain_topic, _ = topic_with_subscription()
    topic = plain_topic + "-retained"
    publisher.create_topic(request={"name": topic, "message_retention_duration": {"seconds": 3600}})
    publisher.publish(topic, b"old").result()
    recording = tmp_path / "tap.jsonl"

    assert (
        main(["tap", topic, "-o", str(recording), "--since", "5m", "--max", "1", "--idle-timeout", "10"]) == 0
    )
    assert json.loads(recording.read_text())["data"] == "old"

    as_long_as_retained = ["--since", "1h", "--max", "1", "--idle-timeout", "10", "--overwrite"]
    assert main(["tap", topic, "-o", str(recording), *as_long_as_retained]) == 0

    assert main(["tap", topic, "--since", "2h"]) == 1
    assert "retains messages only for 1:00:00" in capsys.readouterr().err
    assert main(["tap", plain_topic, "--since", "5m"]) == 1
    assert "does not retain messages" in capsys.readouterr().err
    publisher.delete_topic(request={"topic": topic})


def test_record_gives_the_messages_back_right_away(tmp_path, pubsub):
    from pubsub_replay.cli import main

    publisher, subscriber, topic_with_subscription = pubsub
    topic, subscription = topic_with_subscription()
    for i in range(3):
        publisher.publish(topic, str(i).encode()).result()

    assert main(["record", subscription, "-o", str(tmp_path / "events.jsonl"), "--max", "3"]) == 0

    # Without the release they would come back after the ack deadline, 10 seconds here.
    received = []
    deadline = time.monotonic() + 5
    while len(received) < 3 and time.monotonic() < deadline:
        response = subscriber.pull(request={"subscription": subscription, "max_messages": 3}, timeout=5)
        received += [m.message.data for m in response.received_messages]
    assert sorted(received) == [b"0", b"1", b"2"]


def test_a_running_tap_is_listed_with_its_start(tmp_path, pubsub):
    from pubsub_replay.pubsub import list_tap_subscriptions

    _, _, topic_with_subscription = pubsub
    topic, _ = topic_with_subscription()
    process = tap_process(topic, tmp_path / "tap.jsonl")

    [tap] = [tap for tap in list_tap_subscriptions(PROJECT) if topic.rsplit("/", 1)[-1] in tap.name]
    process.send_signal(signal.SIGINT)
    process.communicate(timeout=20)

    assert abs((datetime.now(UTC) - tap.started).total_seconds()) < 30


def test_tap_whose_subscription_is_deleted_reports_what_it_has(tmp_path, pubsub):
    from pubsub_replay.pubsub import list_tap_subscriptions

    publisher, subscriber, topic_with_subscription = pubsub
    topic, _ = topic_with_subscription()
    process = tap_process(topic, tmp_path / "tap.jsonl")
    publisher.publish(topic, b"hello").result()
    assert "hello" in process.stdout.readline()

    [tap] = [tap for tap in list_tap_subscriptions(PROJECT) if topic.rsplit("/", 1)[-1] in tap.name]
    subscriber.delete_subscription(request={"subscription": tap.name})
    output, errors = process.communicate(timeout=30)

    assert process.returncode == 1
    assert "Recorded 1 message(s)" in output
    assert "error: 404" in errors
    assert "could not delete" not in errors
