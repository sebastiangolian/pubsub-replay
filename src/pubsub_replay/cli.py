"""Command line interface: ``pubsub-replay topics | tap | cleanup | record | show | replay``."""

from __future__ import annotations

import argparse
import os
import re
import sys
from collections.abc import Callable, Iterable, Iterator
from datetime import datetime
from pathlib import Path
from typing import TYPE_CHECKING

from . import __version__
from .push import DEFAULT_SUBSCRIPTION, PushSender
from .recording import (
    Event,
    can_redact,
    check_output,
    iter_selected,
    preview,
    read_recording,
    redact_event,
    write_recording,
)
from .replay import build_plan, run_plan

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
                f"warning: {unread} message(s) have a payload that is not JSON; --redact did not look inside",
                file=sys.stderr,
            )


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

    def progress(events: Iterable[Event]) -> Iterator[Event]:
        nonlocal recorded
        for event in events:
            recorded += 1
            print(f"  [{recorded}] {event.publish_time or '-'} {preview(event)}")
            yield event

    with temporary_subscription(topic) as subscription:
        stop = f"{args.max} message(s)" + (f" or {args.idle_timeout:g}s idle" if args.idle_timeout else "")
        print(f"Tapping {topic} via {short_name(subscription)}; stops after {stop} or Ctrl+C.")
        events = pull_events(subscription, max_messages=args.max, ack=True, idle_timeout=args.idle_timeout)
        try:
            redacted = _redacted(events, set(args.redact or []))
            write_recording(out, progress(redacted), raw=args.raw, append=args.append)
        except KeyboardInterrupt:
            pass
    print(f"{_recorded(recorded, out)}; temporary subscription removed.")
    return 0


def _cmd_cleanup(args: argparse.Namespace, ask: Callable[[str], str] = input) -> int:
    from .pubsub import connect, delete_subscriptions, list_tap_subscriptions

    connect(args.emulator)
    names = list_tap_subscriptions(_project(args))
    if not names:
        print("No tap subscriptions found.")
        return 0
    print("\n".join(names))
    if not args.yes:
        try:
            answer = ask(f"\nDelete {len(names)} subscription(s)? [y/N] ").strip().lower()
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
    redacted = _redacted(events, set(args.redact or []))
    count = write_recording(args.out, redacted, raw=args.raw, append=args.append)
    print(_recorded(count, args.out) + (" (not acked)" if count and not args.ack else ""))
    return 0


def _cmd_show(args: argparse.Namespace) -> int:
    events = read_recording(args.file)
    for i, event in enumerate(events):
        key = f" key={event.ordering_key}" if event.ordering_key else ""
        attrs = f" attrs={event.attributes}" if event.attributes else ""
        print(f"[{i}] {event.publish_time or '-'}{key}{attrs}\n    {preview(event, args.width)}")
    print(f"{len(events)} message(s)")
    return 0


def _cmd_replay(args: argparse.Namespace) -> int:
    events = list(iter_selected(read_recording(args.file), args.select))
    plan = build_plan(events, duplicate=args.duplicate, shuffle=args.shuffle, seed=args.seed)

    def report(i: int, event: Event, result: str) -> None:
        print(f"[{i + 1}/{len(plan)}] {event.message_id or '-'}: {result}")

    if args.dry_run:
        from .pubsub import publishable_attributes

        for i, event in enumerate(plan):
            dropped = publishable_attributes(event.attributes)[1] if args.topic else []
            note = f" (leaving out reserved attributes: {', '.join(dropped)})" if dropped else ""
            report(i, event, f"would send {preview(event)}{note}")
        return 0

    sent = 0

    def count(i: int, event: Event, result: str) -> None:
        nonlocal sent
        sent += 1
        report(i, event, result)

    try:
        if args.push:
            run_plan(
                plan, PushSender(args.push, subscription=args.subscription), delay=args.delay, report=count
            )
        else:
            from .pubsub import TopicPublisher, connect

            topic = _path(args, "topics", args.topic)
            connect(args.emulator)
            _use_region(args, topic)
            TopicPublisher(topic).send_all(plan, delay=args.delay, report=count)
    finally:
        if 0 < sent < len(plan):
            print(f"Stopped after {sent} of {len(plan)} message(s).", file=sys.stderr)
    return 0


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
        "--duplicate", type=positive_int, default=1, metavar="N", help="send each message N times"
    )
    replay.add_argument("--shuffle", action="store_true", help="send in random order")
    replay.add_argument("--seed", type=int, help="seed for --shuffle, to repeat the same order")
    replay.add_argument("--delay", type=seconds, default=0.0, metavar="SEC", help="pause between messages")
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
