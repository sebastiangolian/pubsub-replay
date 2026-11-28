"""Command line interface: ``pubsub-replay record | show | replay``."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from . import __version__
from .push import DEFAULT_SUBSCRIPTION, PushSender
from .recording import Event, iter_selected, preview, read_recording, redact_event, write_recording
from .replay import build_plan, run_plan


def _cmd_record(args: argparse.Namespace) -> int:
    from .pubsub import pull_events, use_emulator

    use_emulator(args.emulator)
    keys = set(args.redact or [])
    events = (
        redact_event(event, keys)
        for event in pull_events(
            args.subscription, max_messages=args.max, ack=args.ack, idle_timeout=args.idle_timeout
        )
    )
    count = write_recording(args.out, events, raw=args.raw)
    print(f"Recorded {count} message(s) to {args.out}" + ("" if args.ack else " (not acked)"))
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
        for i, event in enumerate(plan):
            report(i, event, f"would send {preview(event)}")
        return 0

    if args.push:
        sender = PushSender(args.push, subscription=args.subscription)
    else:
        from .pubsub import TopicPublisher, use_emulator

        use_emulator(args.emulator)
        sender = TopicPublisher(args.topic)
    run_plan(plan, sender, delay=args.delay, report=report)
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pubsub-replay", description="Record, inspect and replay Google Cloud Pub/Sub messages."
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    commands = parser.add_subparsers(dest="command", required=True)

    record = commands.add_parser("record", help="pull messages from a subscription into a JSONL file")
    record.add_argument("subscription", help="projects/<project>/subscriptions/<name>")
    record.add_argument("-o", "--out", type=Path, required=True, help="recording file to write")
    record.add_argument("--max", type=int, default=100, help="stop after this many messages (default: 100)")
    record.add_argument(
        "--ack", action="store_true", help="ack recorded messages (default: leave them in place)"
    )
    record.add_argument(
        "--idle-timeout", type=float, default=5.0, help="stop after N seconds with no messages"
    )
    record.add_argument(
        "--redact", action="append", metavar="KEY", help="mask this attribute/JSON key (repeatable)"
    )
    record.add_argument("--raw", action="store_true", help="store payloads as base64, byte for byte")
    record.add_argument("--emulator", metavar="HOST:PORT", help="use the Pub/Sub emulator at this address")
    record.set_defaults(func=_cmd_record)

    show = commands.add_parser("show", help="list the messages in a recording")
    show.add_argument("file", type=Path)
    show.add_argument("--width", type=int, default=100, help="payload preview width")
    show.set_defaults(func=_cmd_show)

    replay = commands.add_parser("replay", help="send a recording to a topic or a push endpoint")
    replay.add_argument("file", type=Path)
    target = replay.add_mutually_exclusive_group(required=True)
    target.add_argument("--topic", help="publish to projects/<project>/topics/<name>")
    target.add_argument("--push", metavar="URL", help="POST push envelopes to this endpoint")
    replay.add_argument(
        "--subscription", default=DEFAULT_SUBSCRIPTION, help="subscription name in push envelopes"
    )
    replay.add_argument("--select", metavar="0,2-4", help="replay only these messages (0-based, see `show`)")
    replay.add_argument("--duplicate", type=int, default=1, metavar="N", help="send each message N times")
    replay.add_argument("--shuffle", action="store_true", help="send in random order")
    replay.add_argument("--seed", type=int, help="seed for --shuffle, to repeat the same order")
    replay.add_argument("--delay", type=float, default=0.0, metavar="SEC", help="pause between messages")
    replay.add_argument("--dry-run", action="store_true", help="print what would be sent")
    replay.add_argument("--emulator", metavar="HOST:PORT", help="use the Pub/Sub emulator at this address")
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
    except _expected_errors() as e:
        print(f"error: {e}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
