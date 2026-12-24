import socket
from types import SimpleNamespace

import pytest
from google.api_core import exceptions
from google.auth import exceptions as auth_exceptions
from google.cloud import pubsub_v1

from pubsub_replay import connection, publish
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


def test_topic_publisher_batches_without_reordering_or_mixing_keys(requests, monkeypatch):
    monkeypatch.setattr(publish.TopicPublisher, "BATCH_MESSAGES", 2)
    monkeypatch.setattr(publish.TopicPublisher, "BATCH_BYTES", 5)
    plan = [
        Event(d, ordering_key=k) for d, k in [(b"1", "a"), (b"2", "a"), (b"3", "a"), (b"4", "b"), (b"5", "a")]
    ]
    plan += [Event(b"66666", ordering_key="a"), Event(b"7", ordering_key="a")]

    publish.TopicPublisher(TOPIC).send_all(plan)

    assert [[m.data for m in batch] for batch in requests] == [
        [b"1", b"2"],
        [b"3"],
        [b"4"],
        [b"5"],
        [b"66666"],
        [b"7"],
    ]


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
