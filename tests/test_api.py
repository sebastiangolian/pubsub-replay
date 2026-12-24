import base64
import json
import threading

import pytest
from flask import Flask, request
from starlette.applications import Starlette
from starlette.responses import Response
from starlette.routing import Route
from starlette.testclient import TestClient

from pubsub_replay import Event, read_recording, replay_events, write_recording

pytest_plugins = ["pytester"]


class Consumer:
    """An app that remembers what it got and answers with ``statuses``, then 204."""

    def __init__(self, *statuses):
        self.statuses = list(statuses)
        self.bodies = []
        self.headers = []
        self.threads = set()

    def handle(self, body, headers):
        self.bodies.append(body)
        self.headers.append({k.lower(): v for k, v in headers.items()})
        self.threads.add(threading.current_thread())
        return self.statuses.pop(0) if self.statuses else 204

    @property
    def payloads(self):
        return [base64.b64decode(json.loads(body)["message"]["data"]) for body in self.bodies]


def starlette_client(consumer):
    async def push(request):
        return Response(status_code=consumer.handle(await request.body(), request.headers))

    return TestClient(Starlette(routes=[Route("/push", push, methods=["POST"])]))


def flask_client(consumer):
    app = Flask(__name__)

    @app.post("/push")
    def push():
        return "", consumer.handle(request.get_data(), request.headers)

    return app.test_client()


both_clients = pytest.mark.parametrize("make_client", [starlette_client, flask_client])
EVENTS = [Event(b'{"n":1}', {"event": "a"}, "k", "1"), Event(b'{"n":2}', {"event": "b"}, "k", "2")]


@both_clients
def test_replay_through_a_test_client(make_client):
    consumer = Consumer()

    deliveries = replay_events(EVENTS, make_client(consumer), "/push", headers={"X-Token": "t"})

    assert consumer.payloads == [b'{"n":1}', b'{"n":2}']
    assert consumer.headers[0]["x-token"] == "t"
    assert [(d.acked, d.status) for d in deliveries] == [(True, 204), (True, 204)]


@both_clients
def test_unwrapped_replay_through_a_test_client(make_client):
    consumer = Consumer()

    replay_events(
        [Event(b"\x00\xff", {"event": "a"}, message_id="1")], make_client(consumer), "/push", wrapped=False
    )

    assert consumer.bodies == [b"\x00\xff"]
    assert consumer.headers[0]["event"] == "a"
    assert consumer.headers[0]["x-goog-pubsub-message-id"] == "1"


def test_replay_reports_the_last_attempt_of_each_message():
    consumer = Consumer(500, 204, 500, 503)

    deliveries = replay_events(EVENTS, starlette_client(consumer), "/push", attempts=2)

    assert [(d.event.message_id, d.attempt, d.status, d.acked) for d in deliveries] == [
        ("1", 2, 204, True),
        ("2", 2, 503, False),
    ]


def test_replay_with_the_options_of_the_command(tmp_path):
    path = tmp_path / "events.jsonl"
    write_recording(path, EVENTS)
    consumer = Consumer()

    replay_events(path, starlette_client(consumer), "/push", select="1", duplicate=2, set={"data.n": 5})

    assert consumer.payloads == [b'{"n":5}', b'{"n":5}']


def test_replay_to_a_url(push_endpoint):
    [delivery] = replay_events([Event(b"x")], push_endpoint.url)

    assert delivery.acked
    assert len(push_endpoint.requests) == 1


def test_an_error_in_the_app_reaches_the_test():
    async def push(request):
        raise RuntimeError("bug in the consumer")

    client = TestClient(Starlette(routes=[Route("/push", push, methods=["POST"])]))

    with pytest.raises(RuntimeError, match="bug in the consumer"):
        replay_events(EVENTS, client, "/push")


def test_flask_consumer_runs_in_the_thread_of_the_test():
    consumer = Consumer()

    replay_events(EVENTS, flask_client(consumer), "/push")

    assert consumer.threads == {threading.current_thread()}


def test_the_fixture_finds_the_recording_next_to_the_test(pytester):
    write_recording(pytester.path / "events.jsonl", EVENTS)
    pytester.makepyfile(
        """
        class Client:
            def post(self, path, **options):
                assert path == "/push"
                return type("Response", (), {"status_code": 200})

        def test_consumer(replay_events):
            deliveries = replay_events("events.jsonl", Client(), "/push", duplicate=3)
            assert [d.acked for d in deliveries] == [True] * 6
        """
    )

    pytester.runpytest_subprocess().assert_outcomes(passed=1)


def test_replay_to_a_url_with_the_path_apart(push_endpoint):
    base = push_endpoint.url.removesuffix("/pubsub/push")

    assert replay_events([Event(b"x")], base, "/pubsub/push")[0].acked
    assert replay_events([Event(b"x")], base + "/", "pubsub/push")[0].acked

    assert push_endpoint.paths == ["/pubsub/push", "/pubsub/push"]


def test_a_redirect_of_the_app_is_a_nack():
    consumer = Consumer()

    [delivery] = replay_events([Event(b"x")], starlette_client(consumer), "/push/")

    assert (delivery.acked, delivery.status) == (False, 307)
    assert consumer.bodies == []


@both_clients
def test_a_header_replaces_the_one_with_the_same_name(make_client):
    consumer = Consumer()
    event = Event(b"<a/>", {"content-type": "text/xml"})

    replay_events([event], make_client(consumer), "/push", wrapped=False)
    replay_events(
        [event], make_client(consumer), "/push", wrapped=False, headers={"CONTENT-TYPE": "text/plain"}
    )

    assert [headers["content-type"] for headers in consumer.headers] == ["text/xml", "text/plain"]


def test_recordings_can_be_given_as_text_paths(tmp_path):
    path = str(tmp_path / "events.jsonl")

    write_recording(path, EVENTS)

    assert read_recording(path) == EVENTS


def test_where_that_finds_nothing_is_an_error_and_not_a_test_that_passes():
    with pytest.raises(ValueError, match="no message has attributes.event=creatd"):
        replay_events([Event(b"x", {"event": "created"})], "http://x", where={"attributes.event": "creatd"})
