from types import SimpleNamespace

import pytest
from google.api_core import exceptions
from google.cloud import pubsub_v1

from pubsub_replay import pubsub
from pubsub_replay.recording import Event

TOPIC = "projects/p/topics/t"


@pytest.fixture(autouse=True)
def global_endpoint(monkeypatch):
    monkeypatch.setattr(pubsub, "_api_endpoint", None)


class FakePublisher:
    """Stands in for ``pubsub_v1.PublisherClient``; remembers the options and calls it got."""

    instances: list["FakePublisher"] = []
    topic: object = None
    publish_error: Exception | None = None

    def __init__(self, **kwargs):
        self.kwargs = kwargs
        self.published = []
        self.resumed = []
        FakePublisher.instances.append(self)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        pass

    def get_topic(self, request):
        if isinstance(self.topic, Exception):
            raise self.topic
        return self.topic

    def publish(self, topic, data, ordering_key="", **attributes):
        self.published.append((topic, data, ordering_key, attributes))
        error = self.publish_error
        return SimpleNamespace(result=lambda timeout: _raise(error) if error else "msg-1")

    def resume_publish(self, topic, ordering_key):
        self.resumed.append((topic, ordering_key))


def _raise(error):
    raise error


@pytest.fixture
def fake_publisher(monkeypatch):
    FakePublisher.instances = []
    FakePublisher.topic = None
    FakePublisher.publish_error = None
    monkeypatch.setattr(pubsub_v1, "PublisherClient", FakePublisher)
    return FakePublisher


def topic_with_policy(enforce: bool, regions: list[str]):
    return SimpleNamespace(
        message_storage_policy=SimpleNamespace(
            enforce_in_transit=enforce, allowed_persistence_regions=regions
        )
    )


def test_use_region_points_new_clients_at_the_regional_endpoint():
    pubsub.use_region("europe-west3")
    assert pubsub._client_options() == {"api_endpoint": "europe-west3-pubsub.googleapis.com:443"}

    pubsub.use_region(None)
    assert pubsub._client_options() is None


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

    assert pubsub.required_region(TOPIC) == expected


def test_publishable_attributes_leave_out_reserved_keys():
    attributes = {"event": "x", "googclient_schemaname": "s", "googclient_schemaencoding": "BINARY"}

    assert pubsub.publishable_attributes(attributes) == (
        {"event": "x"},
        ["googclient_schemaencoding", "googclient_schemaname"],
    )


def test_topic_publisher_sends_publishable_attributes_through_the_chosen_endpoint(fake_publisher):
    pubsub.use_region("europe-west3")
    publisher = pubsub.TopicPublisher(TOPIC)

    result = publisher.send(Event(b"x", {"event": "a", "googclient_schemaname": "s"}, "k"))

    [client] = fake_publisher.instances
    assert client.kwargs["client_options"] == {"api_endpoint": "europe-west3-pubsub.googleapis.com:443"}
    assert client.published == [(TOPIC, b"x", "k", {"event": "a"})]
    assert result == "published as msg-1 (left out reserved attributes: googclient_schemaname)"


def test_topic_publisher_resumes_the_ordering_key_after_a_failed_publish(fake_publisher):
    fake_publisher.publish_error = exceptions.InternalServerError("boom")
    publisher = pubsub.TopicPublisher(TOPIC)

    with pytest.raises(exceptions.InternalServerError):
        publisher.send(Event(b"x", ordering_key="k"))

    assert fake_publisher.instances[0].resumed == [(TOPIC, "k")]
