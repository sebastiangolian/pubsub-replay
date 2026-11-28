import base64

from pubsub_replay.push import DEFAULT_SUBSCRIPTION, PushSender, push_envelope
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


def test_push_sender_reports_ack_and_nack(push_endpoint):
    sender = PushSender(push_endpoint.url)

    assert sender.send(Event(b"one")) == "HTTP 204 (ack)"
    push_endpoint.status = 500
    assert sender.send(Event(b"two")) == "HTTP 500 (nack)"

    assert [base64.b64decode(r["message"]["data"]) for r in push_endpoint.requests] == [b"one", b"two"]
