import pytest

from pubsub_replay.recording import Event
from pubsub_replay.replay import build_plan, run_plan


class RecordingSender:
    def __init__(self):
        self.sent = []

    def send(self, event):
        self.sent.append(event.data)
        return "ok"


EVENTS = [Event(b"a"), Event(b"b"), Event(b"c")]


def test_duplicates_follow_each_other_like_redeliveries():
    assert [e.data for e in build_plan(EVENTS, duplicate=2)] == [b"a", b"a", b"b", b"b", b"c", b"c"]


def test_shuffle_is_repeatable_with_a_seed_and_keeps_every_delivery():
    first = [e.data for e in build_plan(EVENTS, duplicate=3, shuffle=True, seed=42)]
    second = [e.data for e in build_plan(EVENTS, duplicate=3, shuffle=True, seed=42)]

    assert first == second
    assert sorted(first) == sorted([b"a", b"b", b"c"] * 3)


def test_duplicate_must_be_positive():
    with pytest.raises(ValueError):
        build_plan(EVENTS, duplicate=0)


def test_run_plan_sends_in_order_and_waits_between_messages():
    sender, sleeps, reports = RecordingSender(), [], []

    run_plan(EVENTS, sender, delay=0.5, sleep=sleeps.append, report=lambda i, e, r: reports.append((i, r)))

    assert sender.sent == [b"a", b"b", b"c"]
    assert sleeps == [0.5, 0.5]
    assert reports == [(0, "ok"), (1, "ok"), (2, "ok")]
