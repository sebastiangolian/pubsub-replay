import base64
import socket

import pytest

from pubsub_replay.push import (
    DEFAULT_SUBSCRIPTION,
    PushSender,
    parse_header,
    push_envelope,
    unwrapped_headers,
    with_message_id,
)
from pubsub_replay.recording import Event


def test_envelope_matches_the_pubsub_push_format():
    event = Event(b'{"a":1}', {"type": "created"}, "user-7", "42", "2026-11-28T10:00:00Z")

    envelope = push_envelope(event, "projects/p/subscriptions/s")

    assert envelope == {
        "message": {
            "data": base64.b64encode(b'{"a":1}').decode(),
            "attributes": {"type": "created"},
            "messageId": "42",
            "message_id": "42",
            "publishTime": "2026-11-28T10:00:00Z",
            "publish_time": "2026-11-28T10:00:00Z",
            "orderingKey": "user-7",
        },
        "subscription": "projects/p/subscriptions/s",
    }


def test_envelope_fills_in_ids_for_hand_written_messages():
    message = push_envelope(Event(b"x"))["message"]

    assert message["messageId"] and message["publishTime"].endswith("Z")
    assert "orderingKey" not in message
    assert push_envelope(Event(b"x"))["subscription"] == DEFAULT_SUBSCRIPTION


def test_a_message_keeps_its_own_id():
    assert with_message_id(Event(b"x", message_id="7")).message_id == "7"
    assert with_message_id(Event(b"x")).message_id != with_message_id(Event(b"x")).message_id


@pytest.mark.parametrize(
    ("status", "acked"),
    [
        (200, True),
        (201, True),
        (202, True),
        (204, True),
        (205, False),
        (206, False),
        (404, False),
        (500, False),
    ],
)
def test_push_sender_takes_only_some_statuses_for_an_ack(push_endpoint, status, acked):
    push_endpoint.status = status

    answer = PushSender(push_endpoint.url).send(Event(b"one"))

    assert (answer.acked, answer.text) == (acked, f"HTTP {status}")
    assert [base64.b64decode(r["message"]["data"]) for r in push_endpoint.requests] == [b"one"]


@pytest.mark.parametrize("status", [301, 302, 307])
def test_push_sender_does_not_follow_a_redirect(push_endpoint, status):
    push_endpoint.status = status

    answer = PushSender(push_endpoint.url).send(Event(b"one"))

    assert (answer.acked, answer.text) == (False, f"HTTP {status}")
    assert len(push_endpoint.requests) == 1


def test_push_sender_gives_up_at_the_ack_deadline(push_endpoint):
    push_endpoint.seconds = 0.3

    answer = PushSender(push_endpoint.url, ack_deadline=0.05).send(Event(b"one"))

    assert (answer.acked, answer.text) == (False, "no answer within 0.05 s")


def test_push_sender_adds_headers(push_endpoint):
    PushSender(push_endpoint.url, headers={"Authorization": "Bearer t"}).send(Event(b"one"))

    [headers] = push_endpoint.headers
    assert headers["Authorization"] == "Bearer t"
    assert headers["Content-Type"] == "application/json"


def test_push_sender_numbers_the_attempts_only_when_they_are_limited(push_endpoint):
    PushSender(push_endpoint.url).send(Event(b"one"), 2)
    PushSender(push_endpoint.url, number_attempts=True).send(Event(b"one"), 2)

    assert "deliveryAttempt" not in push_endpoint.requests[0]
    assert push_endpoint.requests[1]["deliveryAttempt"] == 2


def test_push_sender_reports_an_endpoint_that_is_down():
    with socket.create_server(("127.0.0.1", 0)) as server:
        sender = PushSender(f"http://127.0.0.1:{server.getsockname()[1]}/push")
        sender.check()

    with pytest.raises(ConnectionError, match="cannot connect to http://127.0.0.1"):
        sender.check()
    answer = sender.send(Event(b"one"))
    assert not answer.acked and answer.text.startswith("connection failed")


@pytest.mark.parametrize("url", ["localhost:8080/push", "ftp://host/x", "http:///push", "push"])
def test_push_sender_wants_an_http_url(url):
    with pytest.raises(ValueError, match="http:// or https://"):
        PushSender(url)


def test_parse_header():
    assert parse_header("Authorization: Bearer a:b") == ("Authorization", "Bearer a:b")
    for text in ("no colon", ": x", "Two words: x", "X: a\r\nY: b"):
        with pytest.raises(ValueError, match="Name: value"):
            parse_header(text)


def test_unwrapped_push_sends_the_payload_and_puts_the_rest_in_headers(push_endpoint):
    event = Event(b"\x00raw", {"event": "created"}, "user-7", "42", "2026-11-28T10:00:00Z")

    PushSender(push_endpoint.url, "projects/p/subscriptions/s", wrapped=False).send(event)

    assert push_endpoint.bodies == [b"\x00raw"]
    headers = {k.lower(): v for k, v in push_endpoint.headers[0].items()}
    assert headers["event"] == "created"
    assert headers["x-goog-pubsub-subscription-name"] == "projects/p/subscriptions/s"
    assert headers["x-goog-pubsub-message-id"] == "42"
    assert headers["x-goog-pubsub-publish-time"] == "2026-11-28T10:00:00Z"
    assert headers["x-goog-ordering-key"] == "user-7"


def test_unwrapped_push_leaves_out_attributes_that_are_not_valid_headers():
    headers = unwrapped_headers(
        Event(b"x", {"ok": "1", "two words": "2", "line": "a\nb", "łą": "3", "pl": "ł"})
    )

    assert [k for k in headers if not k.startswith("x-goog")] == ["ok"]


def test_unwrapped_push_copes_with_an_ordering_key_that_is_not_a_valid_header(push_endpoint):
    event = Event(b"x", ordering_key="kurs-ż", message_id="1")

    assert PushSender(push_endpoint.url, wrapped=False).send(event).acked

    assert "x-goog-ordering-key" not in {k.lower() for k in push_endpoint.headers[0]}


def test_unwrapped_push_leaves_out_attributes_that_would_break_the_request(push_endpoint):
    event = Event(b'{"abc": 1}', {"content-length": "5", "Host": "evil", "transfer-encoding": "chunked"})

    assert PushSender(push_endpoint.url, wrapped=False).send(event).acked

    assert push_endpoint.bodies == [b'{"abc": 1}']
    assert push_endpoint.headers[0]["Host"].startswith("127.0.0.1")


@pytest.mark.parametrize(
    ("data", "content_type"), [(b'{"a": 1}', "application/json"), (b"\x0a\x02u1", "application/octet-stream")]
)
def test_unwrapped_push_says_what_the_payload_is(push_endpoint, data, content_type):
    PushSender(push_endpoint.url, wrapped=False).send(Event(data))

    assert push_endpoint.headers[0]["Content-Type"] == content_type


def test_a_proxy_is_not_used_for_this_machine(push_endpoint, monkeypatch):
    monkeypatch.setenv("http_proxy", "http://127.0.0.1:1")
    monkeypatch.delenv("no_proxy", raising=False)

    sender = PushSender(push_endpoint.url)
    sender.check()

    assert sender.send(Event(b"x")).acked


def test_a_proxy_is_used_for_other_hosts(push_endpoint, monkeypatch):
    monkeypatch.setenv("http_proxy", push_endpoint.url.removesuffix("/pubsub/push"))
    monkeypatch.delenv("no_proxy", raising=False)
    monkeypatch.setattr("urllib.request.proxy_bypass", lambda host: False)

    sender = PushSender("http://consumer.invalid/push")
    sender.check()

    assert sender.send(Event(b"x")).acked
    assert push_endpoint.paths == ["http://consumer.invalid/push"]
