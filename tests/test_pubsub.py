import socket
import threading
from types import SimpleNamespace

import pytest
from google.api_core import exceptions
from google.auth import exceptions as auth_exceptions
from google.cloud import pubsub_v1

from pubsub_replay import connection, publish, pubsub
from pubsub_replay.recording import Event

TOPIC = "projects/p/topics/t"


@pytest.fixture(autouse=True)
def global_endpoint(monkeypatch):
    monkeypatch.setattr(connection, "_api_endpoint", None)


class FakePublisher:
    """Stands in for ``pubsub_v1.PublisherClient``; remembers the options and calls it got."""

    instances: list["FakePublisher"] = []
    topic: object = None

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        FakePublisher.instances.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass

    def get_topic(self, request):
        if isinstance(self.topic, Exception):
            raise self.topic
        return self.topic


@pytest.fixture
def fake_publisher(monkeypatch):
    FakePublisher.instances = []
    FakePublisher.topic = None
    monkeypatch.setattr(pubsub_v1, "PublisherClient", FakePublisher)
    return FakePublisher


def topic_with_policy(enforce: bool, regions: list[str]):
    return SimpleNamespace(
        message_storage_policy=SimpleNamespace(
            enforce_in_transit=enforce, allowed_persistence_regions=regions
        )
    )


def test_use_region_points_new_clients_at_the_regional_endpoint():
    connection.use_region("europe-west3")
    assert connection.client_options() == {"api_endpoint": "europe-west3-pubsub.googleapis.com:443"}

    connection.use_region(None)
    assert connection.client_options() is None


@pytest.mark.parametrize(
    ("topic", "expected"),
    [
        (topic_with_policy(True, ["europe-west3", "europe-west1"]), "europe-west3"),
        (topic_with_policy(False, ["europe-west3"]), None),
        (topic_with_policy(True, []), None),
        (exceptions.NotFound("no topic"), None),
        (exceptions.PermissionDenied("no pubsub.topics.get"), None),
    ],
)
def test_required_region_follows_the_topic_storage_policy(fake_publisher, topic, expected):
    fake_publisher.topic = topic

    assert connection.required_region(TOPIC) == expected


def test_publishable_attributes_leave_out_reserved_keys():
    attributes = {"event": "x", "googclient_schemaname": "s", "googclient_schemaencoding": "BINARY"}

    assert publish.publishable_attributes(attributes) == (
        {"event": "x"},
        ["googclient_schemaencoding", "googclient_schemaname"],
    )


@pytest.fixture
def requests(monkeypatch, fake_publisher):
    """The publish requests sent, as lists of messages."""
    sent = []

    def publish(client, *, topic, messages, retry, timeout):
        sent.append(messages)
        first = sum(len(batch) for batch in sent[:-1])
        return SimpleNamespace(message_ids=[f"id-{first + i}" for i in range(len(messages))])

    monkeypatch.setattr("google.pubsub_v1.PublisherClient.publish", publish)
    return sent


def test_topic_publisher_sends_publishable_attributes_through_the_chosen_endpoint(fake_publisher, requests):
    connection.use_region("europe-west3")
    reports = []

    publish.TopicPublisher(TOPIC).send_all(
        [Event(b"x", {"event": "a", "topic": "b", "googclient_schemaname": "s"}, "k")],
        report=lambda i, event, result: reports.append((i, result)),
    )

    [client] = fake_publisher.instances
    assert client.kwargs["client_options"] == {"api_endpoint": "europe-west3-pubsub.googleapis.com:443"}
    [[message]] = requests
    assert (message.data, message.ordering_key) == (b"x", "k")
    assert dict(message.attributes) == {"event": "a", "topic": "b"}
    assert reports == [(0, "published as id-0 (left out reserved attributes: googclient_schemaname)")]


def test_topic_publisher_keeps_the_order_of_a_key_and_never_mixes_keys(requests, monkeypatch):
    monkeypatch.setattr(publish.TopicPublisher, "BATCH_MESSAGES", 2)
    monkeypatch.setattr(publish.TopicPublisher, "BATCH_BYTES", 5)
    keys = {"a": [b"1", b"2", b"3", b"66666", b"7"], "b": [b"4", b"5"]}
    plan = [Event(d, ordering_key=k) for k, d in [("a", b"1"), ("b", b"4"), ("a", b"2"), ("a", b"3")]]
    plan += [Event(d, ordering_key=k) for k, d in [("a", b"66666"), ("b", b"5"), ("a", b"7")]]
    reports = []

    publish.TopicPublisher(TOPIC).send_all(plan, report=lambda i, event, result: reports.append((i, event)))

    batches = {key: [[m.data for m in b] for b in requests if b[0].ordering_key == key] for key in keys}
    assert batches == {"a": [[b"1", b"2"], [b"3"], [b"66666"], [b"7"]], "b": [[b"4", b"5"]]}
    assert all(len({m.ordering_key for m in batch}) == 1 for batch in requests)
    assert reports == list(enumerate(plan))


def test_topic_publisher_sends_different_keys_at_the_same_time(monkeypatch, fake_publisher):
    both = threading.Barrier(2, timeout=5)  # breaks unless two requests are under way at once

    def slow_publish(client, *, topic, messages, retry, timeout):
        both.wait()
        return SimpleNamespace(message_ids=[f"id-{m.data.decode()}" for m in messages])

    monkeypatch.setattr("google.pubsub_v1.PublisherClient.publish", slow_publish)
    results = []

    publish.TopicPublisher(TOPIC).send_all(
        [Event(b"1", ordering_key="a"), Event(b"2", ordering_key="b")],
        report=lambda i, event, result: results.append(result),
    )

    assert results == ["published as id-1", "published as id-2"]


def test_topic_publisher_reports_what_got_through_before_an_error(monkeypatch, fake_publisher):
    monkeypatch.setattr(publish.TopicPublisher, "BATCH_MESSAGES", 1)
    b_sent = threading.Event()
    sent = []

    def flaky_publish(client, *, topic, messages, retry, timeout):
        [message] = messages
        if message.data == b"a2":
            assert b_sent.wait(5)
            raise exceptions.PermissionDenied("no")
        sent.append(message.data)
        if message.data == b"b1":
            b_sent.set()
        return SimpleNamespace(message_ids=["id"])

    monkeypatch.setattr("google.pubsub_v1.PublisherClient.publish", flaky_publish)
    plan = [Event(d, ordering_key=k) for d, k in [(b"a1", "a"), (b"a2", "a"), (b"a3", "a"), (b"b1", "b")]]
    reported = []

    with pytest.raises(exceptions.PermissionDenied):
        publish.TopicPublisher(TOPIC).send_all(plan, report=lambda i, event, result: reported.append(i))

    assert reported == [0, 3]
    assert sorted(sent) == [b"a1", b"b1"]  # a3 must not overtake a2


def test_topic_publisher_with_a_delay_sends_one_by_one(requests):
    sleeps = []

    publish.TopicPublisher(TOPIC).send_all([Event(b"1"), Event(b"2")], delay=0.5, sleep=sleeps.append)

    assert [len(batch) for batch in requests] == [1, 1]
    assert sleeps == [0.5]


def test_topic_publisher_refuses_an_empty_message_before_sending_anything(requests):
    plan = [Event(b"1"), Event(b"", {"googclient_schemaname": "s"})]

    with pytest.raises(ValueError, match="message 2 of 2 has no data"):
        publish.TopicPublisher(TOPIC).send_all(plan)
    assert requests == []


@pytest.fixture
def no_emulator(monkeypatch):
    # setenv first, so that the variable a test's ``connect`` sets is removed again afterwards
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", "")


def test_connect_reports_an_emulator_that_is_not_running(no_emulator):
    with socket.create_server(("127.0.0.1", 0)) as server:
        port = server.getsockname()[1]
        connection.connect(f"127.0.0.1:{port}")

    with pytest.raises(ConnectionError, match=f"no Pub/Sub emulator answers at 127.0.0.1:{port}"):
        connection.connect(f"127.0.0.1:{port}")


@pytest.mark.parametrize("address", ["localhost", "http://localhost:8085", ":8085", "localhost:port"])
def test_connect_wants_host_and_port(no_emulator, address):
    with pytest.raises(ConnectionError, match="must be HOST:PORT"):
        connection.connect(address)


@pytest.mark.parametrize(
    ("error", "message"),
    [
        (auth_exceptions.RefreshError("Reauthentication is needed.", {}), "Reauthentication is needed"),
        (auth_exceptions.TransportError("no network"), "cannot reach Google Cloud: no network"),
    ],
)
def test_connect_reports_credentials_that_do_not_work(no_emulator, monkeypatch, error, message):
    credentials = SimpleNamespace(refresh=lambda request: _raise(error))
    monkeypatch.setattr("google.auth.default", lambda scopes: (credentials, "p"))

    with pytest.raises(OSError, match=message):
        connection.connect(None)


def test_connect_reports_missing_credentials(no_emulator, monkeypatch):
    error = auth_exceptions.DefaultCredentialsError("not found")
    monkeypatch.setattr("google.auth.default", lambda scopes: _raise(error))

    with pytest.raises(PermissionError, match="gcloud auth application-default login"):
        connection.connect(None)


def _raise(error):
    raise error


class FakeSubscriber:
    """Answers ``pull`` with the next of ``answers``: an exception to raise or a list of payloads."""

    answers: list = []
    ack_error: Exception | None = None
    calls: list = []

    def __init__(self, **options):
        pass

    def pull(self, request, timeout, retry):
        answer = self.answers.pop(0)
        if isinstance(answer, BaseException):
            raise answer
        return SimpleNamespace(received_messages=[self.received(data) for data in answer])

    def received(self, data):
        message = SimpleNamespace(
            message_id=data.decode(), data=data, attributes={}, ordering_key="", publish_time=None
        )
        return SimpleNamespace(ack_id=f"ack-{data.decode()}", message=message)

    def acknowledge(self, request, timeout):
        self.calls.append(("ack", request["ack_ids"]))
        if self.ack_error:
            error, FakeSubscriber.ack_error = self.ack_error, None
            raise error

    def modify_ack_deadline(self, request, retry, timeout):
        self.calls.append(("release", request["ack_ids"]))

    def delete_subscription(self, request):
        self.calls.append(("delete", request["subscription"]))
        if request["subscription"] == "gone":
            raise exceptions.NotFound("no subscription")

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass

    def close(self):
        self.calls.append(("close",))


@pytest.fixture
def subscriber(monkeypatch):
    monkeypatch.setattr(pubsub_v1, "SubscriberClient", FakeSubscriber)
    monkeypatch.setattr(pubsub.time, "sleep", lambda seconds: None)
    FakeSubscriber.answers, FakeSubscriber.calls, FakeSubscriber.ack_error = [], [], None
    return FakeSubscriber


def pull(*, max_messages=2, ack=True, idle_timeout=None, **options):
    events = pubsub.pull_events(
        "projects/p/subscriptions/s", max_messages=max_messages, ack=ack, idle_timeout=idle_timeout, **options
    )
    return list(events)


def test_pull_goes_on_after_an_outage_and_says_so_once(subscriber):
    down = exceptions.ServiceUnavailable("connection refused")
    subscriber.answers = [[b"1"], down, down, down, [], [b"2"]]
    notes = []

    events = pull(notify=notes.append)

    assert [event.data for event in events] == [b"1", b"2"]
    assert notes == [
        "Pub/Sub does not answer, still trying: 503 connection refused",
        "Pub/Sub answers again.",
    ]


@pytest.mark.parametrize("error", [exceptions.ServiceUnavailable, exceptions.DeadlineExceeded])
def test_pull_records_a_message_once_when_its_ack_was_lost(subscriber, error):
    subscriber.answers = [[b"1"], [b"1", b"2"]]
    subscriber.ack_error = error("gone")

    assert [event.data for event in pull()] == [b"1", b"2"]
    assert subscriber.calls == [("ack", ["ack-1"]), ("ack", ["ack-1", "ack-2"]), ("close",)]


def test_pull_without_ack_releases_what_it_took(subscriber):
    subscriber.answers = [[b"1"], [b"2", b"3"]]

    assert [event.data for event in pull(ack=False)] == [b"1", b"2"]
    assert subscriber.calls == [("release", ["ack-1", "ack-3", "ack-2"]), ("close",)]


def test_pull_ends_quietly_on_ctrl_c_and_releases(subscriber):
    subscriber.answers = [[b"1"], KeyboardInterrupt()]

    assert [event.data for event in pull(ack=False)] == [b"1"]
    assert subscriber.calls == [("release", ["ack-1"]), ("close",)]


def test_pull_fails_when_the_subscription_is_gone(subscriber):
    subscriber.answers = [exceptions.NotFound("no subscription")]

    with pytest.raises(exceptions.NotFound):
        pull()


def test_pull_without_idle_time_takes_what_is_there(subscriber):
    subscriber.answers = [[b"1", b"2"]]

    assert [event.data for event in pull(max_messages=5, idle_timeout=0)] == [b"1", b"2"]


def test_delete_goes_on_past_a_subscription_that_is_gone(subscriber):
    pubsub.delete_subscriptions(["a", "gone", "b"])

    assert subscriber.calls == [("delete", "a"), ("delete", "gone"), ("delete", "b")]


def test_connect_refuses_an_empty_emulator_address(no_emulator, monkeypatch):
    monkeypatch.setattr(connection, "_check_credentials", lambda: pytest.fail("went on to Google Cloud"))

    with pytest.raises(ConnectionError, match="address is empty"):
        connection.connect("")


@pytest.mark.parametrize(
    ("topic", "expected"), [("projects/p/topics/t", "projects/p/topics/t"), ("_deleted-topic_", None)]
)
def test_subscription_topic_of_a_deleted_topic(monkeypatch, topic, expected):
    client = SimpleNamespace(
        get_subscription=lambda request: SimpleNamespace(topic=topic), close=lambda: None
    )
    monkeypatch.setattr(pubsub_v1, "SubscriberClient", lambda **options: client)

    assert connection.subscription_topic("projects/p/subscriptions/s") == expected
