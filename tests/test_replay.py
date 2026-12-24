import threading
import time

import pytest

from pubsub_replay.recording import Event
from pubsub_replay.replay import Answer, RetryPolicy, build_plan, deliver


class Consumer:
    """Nacks each message as many times as ``failures`` says for its payload, then acks it."""

    def __init__(self, failures=None, seconds=0.0):
        self.failures = failures or {}
        self.seconds = seconds
        self.calls = []
        self.in_flight = self.most_in_flight = 0
        self.lock = threading.Lock()

    def send(self, event, attempt):
        with self.lock:
            self.calls.append((event.data, attempt))
            self.in_flight += 1
            self.most_in_flight = max(self.most_in_flight, self.in_flight)
        time.sleep(self.seconds)
        with self.lock:
            self.in_flight -= 1
        return Answer(attempt > self.failures.get(event.data, 0), "answered")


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


def test_deliver_sends_each_message_once_in_order():
    consumer, reports = Consumer({b"b": 99}), []

    last = deliver(EVENTS, consumer, report=reports.append)

    assert consumer.calls == [(b"a", 1), (b"b", 1), (b"c", 1)]
    assert [(d.index, d.answer.acked, d.retry_in) for d in last] == [
        (0, True, None),
        (1, False, None),
        (2, True, None),
    ]
    assert reports == last


def test_deliver_waits_between_messages():
    started = time.monotonic()

    deliver(EVENTS, Consumer(), delay=0.05)

    assert time.monotonic() - started >= 0.1


def test_a_nacked_message_is_retried_while_others_go_on():
    consumer = Consumer({b"a": 2})

    last = deliver(EVENTS, consumer, retry=RetryPolicy(attempts=5, min_backoff=0.02))

    assert consumer.calls == [(b"a", 1), (b"b", 1), (b"c", 1), (b"a", 2), (b"a", 3)]
    assert [(d.attempt, d.answer.acked) for d in last] == [(3, True), (1, True), (1, True)]


def test_a_message_is_given_up_after_the_last_attempt():
    consumer, reports = Consumer({b"a": 99}), []

    [last] = deliver(
        [Event(b"a")], consumer, retry=RetryPolicy(attempts=3, min_backoff=0.01), report=reports.append
    )

    assert (last.attempt, last.answer.acked) == (3, False)
    assert [d.retry_in for d in reports] == [0.01, 0.02, None]


def test_an_ordering_key_holds_back_the_messages_behind_a_failing_one():
    plan = [Event(b"a1", ordering_key="a"), Event(b"a2", ordering_key="a"), Event(b"b1", ordering_key="b")]
    consumer = Consumer({b"a1": 1})

    deliver(plan, consumer, retry=RetryPolicy(attempts=2, min_backoff=0.02), concurrency=3)

    assert consumer.calls.index((b"a1", 2)) < consumer.calls.index((b"a2", 1))
    assert consumer.calls.index((b"b1", 1)) < consumer.calls.index((b"a1", 2))


def test_the_messages_behind_one_that_was_given_up_still_come():
    plan = [Event(b"a1", ordering_key="a"), Event(b"a2", ordering_key="a")]
    consumer = Consumer({b"a1": 99})

    last = deliver(plan, consumer, retry=RetryPolicy(attempts=2, min_backoff=0))

    assert consumer.calls == [(b"a1", 1), (b"a1", 2), (b"a2", 1)]
    assert [d.answer.acked for d in last] == [False, True]


def test_concurrency_limits_the_deliveries_in_flight():
    plan = [Event(str(i).encode()) for i in range(12)]
    consumer = Consumer(seconds=0.02)

    deliver(plan, consumer, concurrency=4)

    assert consumer.most_in_flight == 4
    assert len(consumer.calls) == 12


def test_messages_with_one_ordering_key_never_overlap():
    plan = [Event(str(i).encode(), ordering_key="k") for i in range(5)]
    consumer = Consumer(seconds=0.005)

    deliver(plan, consumer, concurrency=5)

    assert consumer.most_in_flight == 1
    assert [data for data, _ in consumer.calls] == [event.data for event in plan]


def test_an_error_in_the_sender_ends_the_delivery():
    class Broken:
        def send(self, event, attempt):
            raise RuntimeError("bug")

    with pytest.raises(RuntimeError, match="bug"):
        deliver(EVENTS, Broken())


def test_backoff_doubles_up_to_the_maximum():
    retry = RetryPolicy(attempts=2000, min_backoff=10, max_backoff=600)

    assert [retry.backoff(n) for n in (1, 2, 3, 7, 1999)] == [10, 20, 40, 600, 600]


def test_nothing_to_deliver():
    assert deliver([], Consumer()) == []


def test_ctrl_c_takes_in_the_answers_to_what_was_already_sent():
    sent = threading.Barrier(3, timeout=5)

    class Slow:
        def send(self, event, attempt):
            if event.data == b"last":
                raise AssertionError("nothing new may start")
            sent.wait()
            time.sleep(0.05)
            return Answer(True, "ok")

    def interrupt(*args, **kwargs):
        sent.wait()
        raise KeyboardInterrupt

    reported = []
    plan = [Event(b"a"), Event(b"b"), Event(b"last")]
    with pytest.MonkeyPatch.context() as patch, pytest.raises(KeyboardInterrupt):
        patch.setattr("pubsub_replay.replay._time_until", interrupt)
        deliver(plan, Slow(), concurrency=2, report=lambda delivery: reported.append(delivery.index))

    assert sorted(reported) == [0, 1]
