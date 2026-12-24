"""What each command does. The arguments are defined in ``cli``."""

from __future__ import annotations

import argparse
import json
import os
import re
import signal
import sys
import threading
from collections.abc import Callable, Iterable, Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from textwrap import indent

from . import connection, publish, pubsub
from .api import prepare
from .edit import matching_indexes
from .push import DEFAULT_SUBSCRIPTION, PushSender
from .recording import (
    Event,
    check_output,
    event_payload,
    preview,
    printable,
    read_recording,
    redact_event,
    write_recording,
)
from .redaction import Keys
from .replay import Delivery, RetryPolicy, deliver
from .schemas import Schema


def _project(args: argparse.Namespace) -> str:
    project = (
        args.project or os.environ.get("GOOGLE_CLOUD_PROJECT") or os.environ.get("CLOUDSDK_CORE_PROJECT")
    )
    if not project:
        raise ValueError("pass --project (or set GOOGLE_CLOUD_PROJECT)")
    return project


def _path(args: argparse.Namespace, kind: str, name: str) -> str:
    """Accept both a short name and the full ``projects/<project>/<kind>/<name>`` path."""
    if "/" not in name:
        return f"projects/{_project(args)}/{kind}/{name}"
    if not re.fullmatch(rf"projects/[^/]+/{kind}/[^/]+", name):
        raise ValueError(f"expected a name or projects/<project>/{kind}/<name>, got {name!r}")
    return name


def _matching_topics(args: argparse.Namespace) -> list[pubsub.TopicInfo]:
    return [
        t
        for t in pubsub.list_topics(_project(args))
        if not args.match or args.match.lower() in pubsub.short_name(t.name).lower()
    ]


def format_topics(topics: list[pubsub.TopicInfo], numbered: bool = False) -> str:
    lines = []
    for i, topic in enumerate(topics, start=1):
        prefix = f"[{i}] " if numbered else ""
        lines.append(f"{prefix}{pubsub.short_name(topic.name)}  ({len(topic.subscriptions)} subscription(s))")
        for sub in topic.subscriptions:
            detail = f" -> {sub.detail}" if sub.detail else ""
            lines.append(f"{' ' * len(prefix)}    {pubsub.short_name(sub.name)}  [{sub.kind}{detail}]")
    return "\n".join(lines)


def choose_topic(
    topics: list[pubsub.TopicInfo], ask: Callable[[str], str] = input
) -> pubsub.TopicInfo | None:
    """Let the user pick a topic by number; any other text narrows the list. Empty input cancels."""
    shown = topics
    while True:
        if not shown:
            print("No topics match.")
            shown = topics
        print(format_topics(shown, numbered=True))
        try:
            answer = ask("\nTopic number to tap (text filters the list, Enter cancels): ").strip()
        except EOFError:
            raise ValueError("no topic chosen: pass TOPIC when not running in a terminal") from None
        if not answer:
            return None
        if answer.isdigit() and 1 <= int(answer) <= len(shown):
            return shown[int(answer) - 1]
        shown = [t for t in topics if answer.lower() in pubsub.short_name(t.name).lower()]


def _use_region(args: argparse.Namespace, topic: str | None) -> None:
    """Use ``--region``, or the region ``topic``'s storage policy enforces for publish and pull."""
    region = args.region
    if not region and topic and not os.environ.get("PUBSUB_EMULATOR_HOST"):
        region = connection.required_region(topic)
        if region:
            print(
                f"{pubsub.short_name(topic)} only accepts publish and pull in {region};"
                " using its regional endpoint."
            )
    connection.use_region(region)


def _redacted(
    events: Iterable[Event], names: list[str], json_schema: Callable[[Event], Schema | None]
) -> Iterator[Event]:
    keys = Keys(names)
    unread: list[Event] = []
    any_event = False
    try:
        for event in events:
            any_event = True
            yield redact_event(event, keys, unread.append, json_schema)
    finally:
        if any_event and (missing := keys.missing(names)):
            _warn(f"nothing was masked for --redact {', '.join(missing)}: no message had it as a key")
        if unread:
            _warn(
                f"{len(unread)} message(s) have a payload that --redact cannot read in full;"
                " check what is left in it"
            )


def _prepared(args: argparse.Namespace, events: Iterable[Event]) -> Iterator[Event]:
    """What ``tap`` and ``record`` do to pulled events before writing them."""
    # Redaction needs the schema even with --raw, which only changes how the payload is written.
    lookup = pubsub.SchemaLookup(warn=_warn)
    with_schema = pubsub.with_schemas(events, lookup, warn=_warn)
    return _redacted(
        with_schema if args.redact or not args.raw else events, args.redact or [], lookup.for_json
    )


def topics(args: argparse.Namespace) -> int:
    connection.connect(args.emulator)
    topics = _matching_topics(args)
    print(format_topics(topics) if topics else "No topics found.")
    return 0


def tap(args: argparse.Namespace) -> int:
    if args.out:
        check_output(args.out, append=args.append, overwrite=args.overwrite)
    connection.connect(args.emulator)
    if args.topic:
        topic = _path(args, "topics", args.topic)
    else:
        topics = _matching_topics(args)
        if not topics:
            raise ValueError("no topics found")
        chosen = choose_topic(topics)
        if chosen is None:
            print("Cancelled.")
            return 1
        topic = chosen.name
    _use_region(args, topic)

    out = args.out or Path(f"{pubsub.short_name(topic)}-{datetime.now():%Y%m%d-%H%M%S}.jsonl")
    recorded = 0

    def report(event: Event) -> None:
        nonlocal recorded
        recorded += 1
        print(f"  [{recorded}] {event.publish_time or '-'} {preview(event)}", flush=True)

    with (
        _stop_on_termination(),
        pubsub.temporary_subscription(topic, filter=args.filter, since=args.since) as subscription,
    ):
        stop = f"{args.max} message(s)" + (
            f" or {args.idle_timeout:g}s idle" if args.idle_timeout is not None else ""
        )
        # Flushed, because a script may wait for this line before it triggers anything.
        print(
            f"Tapping {topic} via {pubsub.short_name(subscription)}; stops after {stop} or Ctrl+C.",
            flush=True,
        )
        events = pubsub.pull_events(
            subscription, max_messages=args.max, ack=True, idle_timeout=args.idle_timeout, notify=_warn
        )
        try:
            prepared = _prepared(args, events)
            write_recording(out, prepared, raw=args.raw, append=args.append, written=report)
        except KeyboardInterrupt:
            pass
        finally:
            print(_recorded(recorded, out))
    return 0


def _warn(text: str) -> None:
    print(f"warning: {text}", file=sys.stderr, flush=True)


@contextmanager
def _stop_on_termination() -> Iterator[None]:
    """Treat ``kill`` and a closed terminal like Ctrl+C, so that the temporary subscription is deleted."""

    def stop(signum: int, frame: object) -> None:
        raise KeyboardInterrupt

    signals = [signal.SIGTERM, *([signal.SIGHUP] if hasattr(signal, "SIGHUP") else [])]
    if threading.current_thread() is not threading.main_thread():  # only the main one may set handlers
        signals = []
    previous = {s: signal.signal(s, stop) for s in signals}
    try:
        yield
    finally:
        for s, handler in previous.items():
            signal.signal(s, handler)


def _ago(started: datetime | None) -> str:
    if started is None:
        return "start unknown"
    minutes = max(0, int((datetime.now(UTC) - started).total_seconds() // 60))
    return (
        f"started {minutes // 60} h {minutes % 60} min ago" if minutes >= 60 else f"started {minutes} min ago"
    )


def cleanup(args: argparse.Namespace, ask: Callable[[str], str] = input) -> int:
    connection.connect(args.emulator)
    taps = pubsub.list_tap_subscriptions(_project(args))
    if not taps:
        print("No tap subscriptions found.")
        return 0
    for tap in taps:
        print(f"{tap.name}  ({_ago(tap.started)})")
    names = [tap.name for tap in taps]
    if not args.yes:
        try:
            question = (
                f"Delete {len(names)} subscription(s)? This ends taps that are still running, also other"
            )
            answer = ask(f"\n{question} people's. [y/N] ").strip().lower()
        except EOFError:
            raise ValueError("not confirmed: pass --yes when not running in a terminal") from None
        if answer not in ("y", "yes"):
            print("Nothing deleted.")
            return 1
    pubsub.delete_subscriptions(names)
    print(f"Deleted {len(names)} subscription(s).")
    return 0


def _recorded(count: int, out: Path) -> str:
    return f"Recorded {count} message(s) to {out}" if count else f"No messages came; {out} was not written"


def record(args: argparse.Namespace) -> int:
    check_output(args.out, append=args.append, overwrite=args.overwrite)
    connection.connect(args.emulator)
    subscription = _path(args, "subscriptions", args.subscription)
    _use_region(args, None if args.region else connection.subscription_topic(subscription))
    events = pubsub.pull_events(
        subscription, max_messages=args.max, ack=args.ack, idle_timeout=args.idle_timeout, notify=_warn
    )
    redacted = _prepared(args, events)
    count = write_recording(args.out, redacted, raw=args.raw, append=args.append)
    print(_recorded(count, args.out) + (" (not acked)" if count and not args.ack else ""))
    return 0


def show(args: argparse.Namespace) -> int:
    events = read_recording(args.file)
    indexes = matching_indexes(events, args.select, args.where or [])
    for i in indexes:
        event = events[i]
        id_ = f" id={printable(event.message_id)}" if event.message_id else ""
        key = f" key={printable(event.ordering_key)}" if event.ordering_key else ""
        attrs = f" attrs={event.attributes}" if event.attributes else ""
        payload = _full_payload(event) if args.full else preview(event, args.width)
        print(f"[{i}] {printable(event.publish_time) or '-'}{id_}{key}{attrs}\n{indent(payload, '    ')}")
    shown = f"{len(indexes)} of " if len(indexes) != len(events) else ""
    print(f"{shown}{len(events)} message(s)")
    return 0


def _full_payload(event: Event) -> str:
    encoding, value = event_payload(event)
    if encoding in ("text", "base64"):
        return "\n".join(printable(line) for line in value.split("\n"))
    lines = json.dumps(value, ensure_ascii=False, indent=2).split("\n")
    return "\n".join(printable(line) for line in lines)


def replay(args: argparse.Namespace) -> int:
    if args.topic:
        _refuse_push_options(args)
    plan = prepare(
        read_recording(args.file),
        select=args.select,
        where=args.where or [],
        set=dict(args.set or []),
        duplicate=args.duplicate,
        shuffle=args.shuffle,
        seed=args.seed,
        push=bool(args.push),
    )
    if args.dry_run:
        return _print_plan(plan, to_topic=bool(args.topic))
    return _replay_to_push(args, plan) if args.push else _replay_to_topic(args, plan)


def _refuse_push_options(args: argparse.Namespace) -> None:
    names = [
        *("attempts", "min_backoff", "max_backoff", "ack_deadline"),
        *("concurrency", "header", "no_wrapper", "dead_letter", "subscription"),
    ]
    used = [f"--{name.replace('_', '-')}" for name in names if getattr(args, name) is not None]
    if used:
        raise ValueError(f"{', '.join(used)} works only with --push; for a topic, its subscriptions decide")


def _line(i: int, plan: list[Event], result: str) -> str:
    return f"[{i + 1}/{len(plan)}] {printable(plan[i].message_id) or '-'}: {result}"


def _print_plan(plan: list[Event], *, to_topic: bool) -> int:
    for i, event in enumerate(plan):
        dropped = publish.publishable_attributes(event.attributes)[1] if to_topic else []
        note = f" (leaving out reserved attributes: {', '.join(dropped)})" if dropped else ""
        print(_line(i, plan, f"would send {preview(event)}{note}"))
    return 0


def _replay_to_topic(args: argparse.Namespace, plan: list[Event]) -> int:
    sent = 0

    def report(i: int, event: Event, result: str) -> None:
        nonlocal sent
        sent += 1
        print(_line(i, plan, result))

    topic = _path(args, "topics", args.topic)
    connection.connect(args.emulator)
    _use_region(args, topic)
    emulator = os.environ.get("PUBSUB_EMULATOR_HOST")
    where = f"the emulator at {emulator}" if emulator else "Google Cloud"
    print(f"Publishing {len(plan)} message(s) to {topic} on {where}.")
    try:
        publish.TopicPublisher(topic).send_all(plan, delay=args.delay, report=report)
    finally:
        if 0 < sent < len(plan):
            print(f"Stopped after {sent} of {len(plan)} message(s).", file=sys.stderr)
    return 0


def _replay_to_push(args: argparse.Namespace, plan: list[Event]) -> int:
    """Deliver ``plan`` and sum it up; the exit code is 1 when a message was not acked in the end."""
    min_backoff = 1.0 if args.min_backoff is None else args.min_backoff
    max_backoff = max(60.0, min_backoff) if args.max_backoff is None else args.max_backoff
    if args.min_backoff is None:
        min_backoff = min(min_backoff, max_backoff)
    retry = RetryPolicy(args.attempts or 1, min_backoff, max_backoff)
    sender = PushSender(
        args.push,
        subscription=args.subscription or DEFAULT_SUBSCRIPTION,
        ack_deadline=10.0 if args.ack_deadline is None else args.ack_deadline,
        headers=dict(args.header or []),
        number_attempts=retry.attempts > 1,
        wrapped=not args.no_wrapper,
    )
    if args.dead_letter:
        check_output(args.dead_letter, hint="choose another file for the dead letters")
    sender.check()
    deliveries = 0
    acked: set[int] = set()
    failed: set[int] = set()

    def report(delivery: Delivery) -> None:
        nonlocal deliveries
        deliveries += 1
        result = f"{delivery.answer.text} ({'ack' if delivery.answer.acked else 'nack'})"
        if retry.attempts > 1:
            result += f", attempt {delivery.attempt} of {retry.attempts}"
        if delivery.answer.acked:
            acked.add(delivery.index)
        elif delivery.retry_in is None:
            failed.add(delivery.index)
        else:
            result += f", next in {delivery.retry_in:g} s"
        print(_line(delivery.index, plan, f"{result} [{delivery.seconds * 1000:.0f} ms]"), flush=True)

    try:
        deliver(plan, sender, retry=retry, concurrency=args.concurrency or 1, delay=args.delay, report=report)
    finally:
        unfinished = len(plan) - len(acked) - len(failed)
        print(
            f"{len(plan)} message(s): {len(acked)} acked, {len(failed)} not acked"
            + (f", {unfinished} unfinished" if unfinished else "")
            + f"; {deliveries} delivery attempt(s)"
        )
        if args.dead_letter and len(acked) < len(plan):
            # After Ctrl+C also what was not finished. The copies made by --duplicate are the same object.
            once = {id(event): event for i, event in enumerate(plan) if i not in acked}
            write_recording(args.dead_letter, once.values(), exact=True)
            print(f"Wrote {len(once)} message(s) that were not acked to {args.dead_letter}")
    return 1 if failed else 0
