"""Turning a recording into a sequence of deliveries: duplicates, shuffling, pacing, retries."""

from __future__ import annotations

import heapq
import random
import time
from collections import deque
from collections.abc import Callable, Iterator
from concurrent.futures import FIRST_COMPLETED, Executor, Future, ThreadPoolExecutor, wait
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Protocol

from .recording import Event


@dataclass(frozen=True)
class Answer:
    """What the consumer did with one delivery."""

    acked: bool
    text: str
    status: int | None = None  # the HTTP status, if there was an answer


@dataclass(frozen=True)
class Delivery:
    """One attempt to deliver the message at ``index`` in the plan."""

    index: int
    event: Event
    attempt: int
    answer: Answer
    seconds: float
    retry_in: float | None = None  # None: acked, or out of attempts

    @property
    def acked(self) -> bool:
        return self.answer.acked

    @property
    def status(self) -> int | None:
        return self.answer.status


@dataclass(frozen=True)
class RetryPolicy:
    """The retry policy and dead letter limit of a subscription; the defaults deliver only once."""

    attempts: int = 1
    min_backoff: float = 1.0
    max_backoff: float = 60.0

    def __post_init__(self):
        if self.attempts < 1:
            raise ValueError("attempts must be at least 1")
        if self.max_backoff < self.min_backoff:
            raise ValueError("the maximum backoff is shorter than the minimum")

    def backoff(self, attempt: int) -> float:
        """How long to wait after failed attempt number ``attempt``: doubles up to the maximum."""
        return min(self.max_backoff, self.min_backoff * 2 ** min(attempt - 1, 60))


class _InThisThread(Executor):
    """Runs a delivery right away, so that a consumer called in-process shares the caller's thread."""

    def submit(self, fn, /, *args, **kwargs) -> Future:
        future: Future = Future()
        try:
            future.set_result(fn(*args, **kwargs))
        except Exception as e:
            future.set_exception(e)
        return future


class Sender(Protocol):
    def send(self, event: Event, attempt: int) -> Answer: ...


def build_plan(
    events: list[Event], *, duplicate: int = 1, shuffle: bool = False, seed: int | None = None
) -> list[Event]:
    """Repeat each event ``duplicate`` times (back to back, like a redelivery) and optionally shuffle."""
    if duplicate < 1:
        raise ValueError("duplicate must be at least 1")
    plan = [event for event in events for _ in range(duplicate)]
    if shuffle:
        random.Random(seed).shuffle(plan)
    return plan


def deliver(
    plan: list[Event],
    sender: Sender,
    *,
    retry: RetryPolicy | None = None,
    concurrency: int = 1,
    delay: float = 0.0,
    report: Callable[[Delivery], None] = lambda delivery: None,
) -> list[Delivery]:
    """Deliver ``plan`` the way a push subscription does and return the last delivery of each message.

    Up to ``concurrency`` deliveries are in flight at once, started in the order of the plan. A message that
    is not acked is delivered again after a backoff, while others go on. Messages with the same ordering key
    are delivered one at a time, so a failing one holds back those behind it until it is acked or given up.
    """
    if concurrency < 1:
        raise ValueError("concurrency must be at least 1")
    retry = retry or RetryPolicy()
    # A lane is a run of messages that must wait for each other; only its first message can be delivered.
    lanes: dict[object, deque[int]] = {}
    for i, event in enumerate(plan):
        lanes.setdefault(event.ordering_key or i, deque()).append(i)
    attempts = [0] * len(plan)
    last: list[Delivery | None] = [None] * len(plan)
    ready = [lane[0] for lane in lanes.values()]  # heap of message indexes
    heapq.heapify(ready)
    waiting: list[tuple[float, int]] = []  # heap of (time of the next attempt, message index)
    running: dict[Future, int] = {}
    next_start = 0.0

    def attempt(i: int) -> tuple[Answer, float]:
        started = time.monotonic()
        return sender.send(plan[i], attempts[i]), time.monotonic() - started

    def finish(future: Future) -> None:
        i = running.pop(future)
        answer, seconds = future.result()
        again = not answer.acked and attempts[i] < retry.attempts
        retry_in = retry.backoff(attempts[i]) if again else None
        delivery = last[i] = Delivery(i, plan[i], attempts[i], answer, seconds, retry_in)
        if retry_in is not None:
            heapq.heappush(waiting, (time.monotonic() + retry_in, i))
        else:
            lane = lanes[plan[i].ordering_key or i]
            lane.popleft()
            if lane:
                heapq.heappush(ready, lane[0])
        report(delivery)

    pool = _InThisThread() if concurrency == 1 else ThreadPoolExecutor(max_workers=concurrency)
    with _finishing(running, finish), pool:
        while ready or waiting or running:
            now = time.monotonic()
            while waiting and waiting[0][0] <= now:
                heapq.heappush(ready, heapq.heappop(waiting)[1])
            while ready and len(running) < concurrency and next_start <= now:
                i = heapq.heappop(ready)
                attempts[i] += 1
                running[pool.submit(attempt, i)] = i
                next_start = now + delay
            pause = _time_until(
                [waiting[0][0]] if waiting else [],
                [next_start] if ready and len(running) < concurrency else [],
            )
            if not running:
                time.sleep(pause or 0.0)
                continue
            for future in wait(running, timeout=pause, return_when=FIRST_COMPLETED).done:
                finish(future)
    return [delivery for delivery in last if delivery is not None]


@contextmanager
def _finishing(running: dict[Future, int], finish: Callable[[Future], None]) -> Iterator[None]:
    """Take in the answers that came while the pool shut down after Ctrl+C.

    It waits for what was already sent, unless Ctrl+C is pressed again.
    """
    try:
        yield
    except KeyboardInterrupt:
        for future in [future for future in running if future.done()]:
            if future.exception() is None:
                finish(future)
        raise


def _time_until(*moments: list[float]) -> float | None:
    """Seconds until the earliest of ``moments``, or None when there is none to wait for."""
    times = [moment for group in moments for moment in group]
    return max(0.0, min(times) - time.monotonic()) if times else None
