"""Command line interface: ``pubsub-replay topics | tap | cleanup | record | show | replay``."""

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
from datetime import UTC, datetime, timedelta
from pathlib import Path
from textwrap import indent
from typing import TYPE_CHECKING, Any

from . import __version__
from .api import prepare
from .edit import parse_assignment
from .push import DEFAULT_SUBSCRIPTION, PushSender, parse_header
from .recording import (
    Event,
    can_redact,
    check_output,
    event_payload,
    preview,
    printable,
    read_recording,
    redact_event,
    selected_indexes,
    write_recording,
)
from .replay import Delivery, RetryPolicy, deliver

if TYPE_CHECKING:
    from .pubsub import TopicInfo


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


def _matching_topics(args: argparse.Namespace) -> list[TopicInfo]:
    from .pubsub import list_topics

    return [t for t in list_topics(_project(args)) if not args.match or args.match.lower() in t.name.lower()]


def format_topics(topics: list[TopicInfo], numbered: bool = False) -> str:
    from .pubsub import short_name

    lines = []
    for i, topic in enumerate(topics, start=1):
        prefix = f"[{i}] " if numbered else ""
        lines.append(f"{prefix}{short_name(topic.name)}  ({len(topic.subscriptions)} subscription(s))")
        for sub in topic.subscriptions:
            detail = f" -> {sub.detail}" if sub.detail else ""
            lines.append(f"{' ' * len(prefix)}    {short_name(sub.name)}  [{sub.kind}{detail}]")
    return "\n".join(lines)


def choose_topic(topics: list[TopicInfo], ask: Callable[[str], str] = input) -> TopicInfo | None:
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
        shown = [t for t in topics if answer.lower() in t.name.lower()]


def _use_region(args: argparse.Namespace, topic: str | None) -> None:
    """Use ``--region``, or the region ``topic``'s storage policy enforces for publish and pull."""
    from .pubsub import required_region, short_name, use_region

    region = args.region
    if not region and topic and not os.environ.get("PUBSUB_EMULATOR_HOST"):
        region = required_region(topic)
        if region:
            print(
                f"{short_name(topic)} only accepts publish and pull in {region}; using its regional endpoint."
            )
    use_region(region)


def _redacted(events: Iterable[Event], keys: set[str]) -> Iterator[Event]:
    unread = 0
    try:
        for event in events:
            unread += bool(keys) and not can_redact(event)
            yield redact_event(event, keys)
    finally:
        if unread:
            print(
                f"warning: {unread} message(s) have a payload that --redact cannot read; it was not masked",
                file=sys.stderr,
            )


def _prepared(args: argparse.Namespace, events: Iterable[Event]) -> Iterator[Event]:
    """What ``tap`` and ``record`` do to pulled events before writing them."""
    from .pubsub import with_schemas

    # Redaction needs the schema even with --raw, which only changes how the payload is written.
    with_schema = with_schemas(events, warn=lambda text: print(f"warning: {text}", file=sys.stderr))
    return _redacted(with_schema if args.redact or not args.raw else events, set(args.redact or []))


def _cmd_topics(args: argparse.Namespace) -> int:
    from .pubsub import connect

    connect(args.emulator)
    topics = _matching_topics(args)
    print(format_topics(topics) if topics else "No topics found.")
    return 0


def _cmd_tap(args: argparse.Namespace) -> int:
    from .pubsub import connect, pull_events, short_name, temporary_subscription

    if args.out:
        check_output(args.out, append=args.append, overwrite=args.overwrite)
    connect(args.emulator)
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

    out = args.out or Path(f"{short_name(topic)}-{datetime.now():%Y%m%d-%H%M%S}.jsonl")
    recorded = 0

    def report(event: Event) -> None:
        nonlocal recorded
        recorded += 1
        print(f"  [{recorded}] {event.publish_time or '-'} {preview(event)}", flush=True)

    with (
        _stop_on_termination(),
        temporary_subscription(topic, filter=args.filter, since=args.since) as subscription,
    ):
        stop = f"{args.max} message(s)" + (f" or {args.idle_timeout:g}s idle" if args.idle_timeout else "")
        print(f"Tapping {topic} via {short_name(subscription)}; stops after {stop} or Ctrl+C.")
        events = pull_events(subscription, max_messages=args.max, ack=True, idle_timeout=args.idle_timeout)
        try:
            prepared = _prepared(args, events)
            write_recording(out, prepared, raw=args.raw, append=args.append, written=report)
        except KeyboardInterrupt:
            pass
    print(f"{_recorded(recorded, out)}; temporary subscription removed.")
    return 0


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


def _cmd_cleanup(args: argparse.Namespace, ask: Callable[[str], str] = input) -> int:
    from .pubsub import connect, delete_subscriptions, list_tap_subscriptions

    connect(args.emulator)
    taps = list_tap_subscriptions(_project(args))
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
    delete_subscriptions(names)
    print(f"Deleted {len(names)} subscription(s).")
    return 0


def _recorded(count: int, out: Path) -> str:
    return f"Recorded {count} message(s) to {out}" if count else f"No messages came; {out} was not written"


def _cmd_record(args: argparse.Namespace) -> int:
    from .pubsub import connect, pull_events, subscription_topic

    check_output(args.out, append=args.append, overwrite=args.overwrite)
    connect(args.emulator)
    subscription = _path(args, "subscriptions", args.subscription)
    _use_region(args, None if args.region else subscription_topic(subscription))
    events = pull_events(subscription, max_messages=args.max, ack=args.ack, idle_timeout=args.idle_timeout)
    redacted = _prepared(args, events)
    count = write_recording(args.out, redacted, raw=args.raw, append=args.append)
    print(_recorded(count, args.out) + (" (not acked)" if count and not args.ack else ""))
    return 0


def _cmd_show(args: argparse.Namespace) -> int:
    events = read_recording(args.file)
    indexes = list(selected_indexes(events, args.select))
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


def _cmd_replay(args: argparse.Namespace) -> int:
    if args.topic:
        _refuse_push_options(args)
    plan = prepare(
        read_recording(args.file),
        select=args.select,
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
    names = ("attempts", "min_backoff", "max_backoff", "ack_deadline", "concurrency", "header", "no_wrapper")
    names += ("dead_letter",)
    used = [f"--{name.replace('_', '-')}" for name in names if getattr(args, name) is not None]
    if used:
        raise ValueError(f"{', '.join(used)} works only with --push; for a topic, its subscriptions decide")


def _line(i: int, plan: list[Event], result: str) -> str:
    return f"[{i + 1}/{len(plan)}] {printable(plan[i].message_id) or '-'}: {result}"


def _print_plan(plan: list[Event], *, to_topic: bool) -> int:
    from .pubsub import publishable_attributes

    for i, event in enumerate(plan):
        dropped = publishable_attributes(event.attributes)[1] if to_topic else []
        note = f" (leaving out reserved attributes: {', '.join(dropped)})" if dropped else ""
        print(_line(i, plan, f"would send {preview(event)}{note}"))
    return 0


def _replay_to_topic(args: argparse.Namespace, plan: list[Event]) -> int:
    from .pubsub import TopicPublisher, connect

    sent = 0

    def report(i: int, event: Event, result: str) -> None:
        nonlocal sent
        sent += 1
        print(_line(i, plan, result))

    topic = _path(args, "topics", args.topic)
    connect(args.emulator)
    _use_region(args, topic)
    emulator = os.environ.get("PUBSUB_EMULATOR_HOST")
    where = f"the emulator at {emulator}" if emulator else "Google Cloud"
    print(f"Publishing {len(plan)} message(s) to {topic} on {where}.")
    try:
        TopicPublisher(topic).send_all(plan, delay=args.delay, report=report)
    finally:
        if 0 < sent < len(plan):
            print(f"Stopped after {sent} of {len(plan)} message(s).", file=sys.stderr)
    return 0


def _replay_to_push(args: argparse.Namespace, plan: list[Event]) -> int:
    """Deliver ``plan`` and sum it up; the exit code is 1 when a message was not acked in the end."""
    min_backoff = 1.0 if args.min_backoff is None else args.min_backoff
    max_backoff = max(60.0, min_backoff) if args.max_backoff is None else args.max_backoff
    retry = RetryPolicy(args.attempts or 1, min_backoff, max_backoff)
    sender = PushSender(
        args.push,
        subscription=args.subscription,
        ack_deadline=10.0 if args.ack_deadline is None else args.ack_deadline,
        headers=dict(args.header or []),
        number_attempts=retry.attempts > 1,
        wrapped=not args.no_wrapper,
    )
    if args.dead_letter:
        check_output(args.dead_letter)
    sender.check()
    acked, deliveries = 0, 0
    failed: list[int] = []

    def report(delivery: Delivery) -> None:
        nonlocal acked, deliveries
        deliveries += 1
        result = f"{delivery.answer.text} ({'ack' if delivery.answer.acked else 'nack'})"
        if retry.attempts > 1:
            result += f", attempt {delivery.attempt} of {retry.attempts}"
        if delivery.answer.acked:
            acked += 1
        elif delivery.retry_in is None:
            failed.append(delivery.index)
        else:
            result += f", next in {delivery.retry_in:g} s"
        print(_line(delivery.index, plan, f"{result} [{delivery.seconds * 1000:.0f} ms]"), flush=True)

    try:
        deliver(plan, sender, retry=retry, concurrency=args.concurrency or 1, delay=args.delay, report=report)
    finally:
        unfinished = len(plan) - acked - len(failed)
        print(
            f"{len(plan)} message(s): {acked} acked, {len(failed)} not acked"
            + (f", {unfinished} unfinished" if unfinished else "")
            + f"; {deliveries} delivery attempt(s)"
        )
        if args.dead_letter and failed:
            once = {plan[i].message_id: plan[i] for i in sorted(failed)}  # duplicates share the id
            write_recording(args.dead_letter, once.values())
            print(f"Wrote {len(once)} message(s) that were not acked to {args.dead_letter}")
    return 1 if failed else 0


def positive_int(text: str) -> int:
    value = int(text)
    if value < 1:
        raise argparse.ArgumentTypeError("must be at least 1")
    return value


def seconds(text: str) -> float:
    value = float(text)
    if not 0 <= value < float("inf"):
        raise argparse.ArgumentTypeError("must be 0 or more seconds")
    return value


def moment(text: str) -> datetime:
    """Read a point in the past: ``90s``, ``15m``, ``2h`` or ``1d`` ago, or an ISO 8601 time."""
    now = datetime.now(UTC)
    if match := re.fullmatch(r"(\d+)([smhd])", text):
        unit = {"s": "seconds", "m": "minutes", "h": "hours", "d": "days"}[match[2]]
        try:
            return now - timedelta(**{unit: int(match[1])})
        except OverflowError:
            raise argparse.ArgumentTypeError(f"{text} is too long ago") from None
    try:
        time = datetime.fromisoformat(text).astimezone(UTC)  # without an offset: local time
    except ValueError:
        raise argparse.ArgumentTypeError(
            f"expected e.g. 15m, 2h, 1d or 2026-01-31T12:00, got {text!r}"
        ) from None
    if time > now:
        raise argparse.ArgumentTypeError(f"{text} is in the future")
    return time


def assignment(text: str) -> tuple[str, Any]:
    try:
        return parse_assignment(text)
    except ValueError as e:
        raise argparse.ArgumentTypeError(str(e)) from None


def header(text: str) -> tuple[str, str]:
    try:
        return parse_header(text)
    except ValueError as e:
        raise argparse.ArgumentTypeError(str(e)) from None


def _add_existing_file_options(command: argparse.ArgumentParser) -> None:
    group = command.add_mutually_exclusive_group()
    group.add_argument("--append", action="store_true", help="add to the file if it already exists")
    group.add_argument("--overwrite", action="store_true", help="replace the file if it already exists")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pubsub-replay", description="Record, inspect and replay Google Cloud Pub/Sub messages."
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    commands = parser.add_subparsers(dest="command", required=True)

    topics = commands.add_parser("topics", help="list the project's topics with their subscriptions")
    topics.add_argument("--project", help="GCP project id (default: $GOOGLE_CLOUD_PROJECT)")
    topics.add_argument("--match", metavar="TEXT", help="only topics whose name contains TEXT")
    topics.add_argument("--emulator", metavar="HOST:PORT", help="use the Pub/Sub emulator at this address")
    topics.set_defaults(func=_cmd_topics)

    tap = commands.add_parser(
        "tap",
        help="record a topic through a temporary subscription, without taking messages from its consumers",
    )
    tap.add_argument("topic", nargs="?", help="topic name or full path; omit to pick from a list")
    tap.add_argument("--project", help="GCP project id (default: $GOOGLE_CLOUD_PROJECT)")
    tap.add_argument(
        "--match", metavar="TEXT", help="when picking, only list topics whose name contains TEXT"
    )
    tap.add_argument(
        "--filter",
        default="",
        metavar="EXPR",
        help="""only messages that match this Pub/Sub filter, e.g. 'attributes.event = "created"'""",
    )
    tap.add_argument(
        "--since",
        type=moment,
        metavar="WHEN",
        help="also bring back older messages, e.g. 15m, 2h or 2026-01-31T12:00 (the topic must retain them)",
    )
    tap.add_argument("-o", "--out", type=Path, help="recording file (default: <topic>-<timestamp>.jsonl)")
    _add_existing_file_options(tap)
    tap.add_argument("--max", type=positive_int, default=100, help="stop after N messages (default: 100)")
    tap.add_argument(
        "--idle-timeout",
        type=seconds,
        help="stop after N seconds without messages (default: Ctrl+C)",
    )
    tap.add_argument(
        "--redact", action="append", metavar="KEY", help="mask this attribute/JSON key (repeatable)"
    )
    tap.add_argument("--raw", action="store_true", help="store payloads as base64, byte for byte")
    tap.add_argument("--emulator", metavar="HOST:PORT", help="use the Pub/Sub emulator at this address")
    tap.add_argument(
        "--region", help="use this region's endpoint (default: the one the topic's storage policy enforces)"
    )
    tap.set_defaults(func=_cmd_tap)

    cleanup = commands.add_parser(
        "cleanup", help="delete subscriptions that tap left behind, e.g. after it was killed"
    )
    cleanup.add_argument("--project", help="GCP project id (default: $GOOGLE_CLOUD_PROJECT)")
    cleanup.add_argument("--yes", action="store_true", help="delete without asking")
    cleanup.add_argument("--emulator", metavar="HOST:PORT", help="use the Pub/Sub emulator at this address")
    cleanup.set_defaults(func=_cmd_cleanup)

    record = commands.add_parser("record", help="pull messages from a subscription into a JSONL file")
    record.add_argument("subscription", help="subscription name or full path")
    record.add_argument("--project", help="GCP project id (default: $GOOGLE_CLOUD_PROJECT)")
    record.add_argument("-o", "--out", type=Path, required=True, help="recording file to write")
    _add_existing_file_options(record)
    record.add_argument("--max", type=positive_int, default=100, help="stop after N messages (default: 100)")
    record.add_argument(
        "--ack", action="store_true", help="ack recorded messages (default: leave them in place)"
    )
    record.add_argument(
        "--idle-timeout", type=seconds, default=5.0, help="stop after N seconds with no messages"
    )
    record.add_argument(
        "--redact", action="append", metavar="KEY", help="mask this attribute/JSON key (repeatable)"
    )
    record.add_argument("--raw", action="store_true", help="store payloads as base64, byte for byte")
    record.add_argument("--emulator", metavar="HOST:PORT", help="use the Pub/Sub emulator at this address")
    record.add_argument(
        "--region", help="use this region's endpoint (default: the one the topic's storage policy enforces)"
    )
    record.set_defaults(func=_cmd_record)

    show = commands.add_parser("show", help="list the messages in a recording")
    show.add_argument("file", type=Path)
    show.add_argument("--width", type=positive_int, default=100, help="payload preview width")
    show.add_argument("--full", action="store_true", help="print whole payloads, JSON indented")
    show.add_argument("--select", metavar="0,2-4,7-", help="show only these messages")
    show.set_defaults(func=_cmd_show)

    replay = commands.add_parser("replay", help="send a recording to a topic or a push endpoint")
    replay.add_argument("file", type=Path)
    target = replay.add_mutually_exclusive_group(required=True)
    target.add_argument("--topic", help="publish to this topic (name or full path)")
    target.add_argument("--push", metavar="URL", help="POST push envelopes to this endpoint")
    replay.add_argument("--project", help="GCP project id for --topic (default: $GOOGLE_CLOUD_PROJECT)")
    replay.add_argument(
        "--subscription", default=DEFAULT_SUBSCRIPTION, help="subscription name in push envelopes"
    )
    replay.add_argument(
        "--select", metavar="0,2-4,7-", help="replay only these messages (numbered as in `show`)"
    )
    replay.add_argument(
        "--set",
        action="append",
        type=assignment,
        metavar="PATH=VALUE",
        help="change a value in every message, e.g. data.user.id=7 or attributes.event=x (repeatable)",
    )
    replay.add_argument(
        "--duplicate", type=positive_int, default=1, metavar="N", help="send each message N times"
    )
    replay.add_argument("--shuffle", action="store_true", help="send in random order")
    replay.add_argument("--seed", type=int, help="seed for --shuffle, to repeat the same order")
    replay.add_argument("--delay", type=seconds, default=0.0, metavar="SEC", help="pause between messages")
    push = replay.add_argument_group(
        "push delivery",
        "Behave like a push subscription. Pub/Sub's own backoff defaults are 10 and 600 seconds.",
    )
    push.add_argument(
        "--attempts",
        type=positive_int,
        metavar="N",
        help="deliver a nacked message up to N times (default: 1)",
    )
    push.add_argument(
        "--min-backoff", type=seconds, metavar="SEC", help="wait before the second attempt (default: 1)"
    )
    push.add_argument(
        "--max-backoff", type=seconds, metavar="SEC", help="the wait doubles up to this (default: 60)"
    )
    push.add_argument(
        "--ack-deadline",
        type=seconds,
        metavar="SEC",
        help="no answer within this time is a nack (default: 10)",
    )
    push.add_argument(
        "--concurrency", type=positive_int, metavar="N", help="deliveries in flight at once (default: 1)"
    )
    push.add_argument(
        "--header",
        action="append",
        type=header,
        metavar="'NAME: VALUE'",
        help="add an HTTP header (repeatable)",
    )
    push.add_argument(
        "--no-wrapper",
        action="store_true",
        default=None,
        help="send the bare payload, with attributes and metadata in HTTP headers",
    )
    push.add_argument(
        "--dead-letter",
        type=Path,
        metavar="FILE",
        help="record the messages that were not acked in this file",
    )
    replay.add_argument("--dry-run", action="store_true", help="print what would be sent")
    replay.add_argument("--emulator", metavar="HOST:PORT", help="use the Pub/Sub emulator at this address")
    replay.add_argument(
        "--region", help="use this region's endpoint (default: the one the topic's storage policy enforces)"
    )
    replay.set_defaults(func=_cmd_replay)
    return parser


def _expected_errors() -> tuple[type[BaseException], ...]:
    errors: tuple[type[BaseException], ...] = (OSError, ValueError, IndexError)
    try:
        from google.api_core.exceptions import GoogleAPIError
    except ImportError:
        return errors
    return (*errors, GoogleAPIError)


def main(argv: list[str] | None = None) -> int:
    os.environ.setdefault("GRPC_VERBOSITY", "ERROR")  # read on import; gRPC logs harmless notes otherwise
    args = build_parser().parse_args(argv)
    try:
        return args.func(args)
    except KeyboardInterrupt:
        print("Interrupted.", file=sys.stderr)
        return 130
    except BrokenPipeError:  # e.g. `pubsub-replay show events.jsonl | head`
        os.dup2(os.open(os.devnull, os.O_WRONLY), sys.stdout.fileno())
        return 1
    except _expected_errors() as e:
        print(f"error: {e or type(e).__name__}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
