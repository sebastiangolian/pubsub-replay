"""Command line interface: ``pubsub-replay topics | tap | cleanup | record | show | replay``."""

from __future__ import annotations

import argparse
import os
import re
import sys
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from . import __version__, commands
from .edit import parse_assignment, parse_condition
from .push import parse_header


def filled(text: str) -> str:
    """Refuse an empty value, which usually comes from an unset shell variable."""
    if not text.strip():
        raise argparse.ArgumentTypeError("must not be empty")
    return text


def key_names(text: str) -> list[str]:
    return [filled(name).strip() for name in text.split(",")]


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


def condition(text: str) -> tuple[str, str]:
    try:
        return parse_condition(text)
    except ValueError as e:
        raise argparse.ArgumentTypeError(str(e)) from None


def header(text: str) -> tuple[str, str]:
    try:
        return parse_header(text)
    except ValueError as e:
        raise argparse.ArgumentTypeError(str(e)) from None


def _add_where_option(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--where",
        action="append",
        type=condition,
        metavar="PATH=VALUE",
        help="only messages with this value, e.g. attributes.event=created or data.user.id=7"
        " (repeatable: all have to match)",
    )


def _add_existing_file_options(command: argparse.ArgumentParser) -> None:
    group = command.add_mutually_exclusive_group()
    group.add_argument("--append", action="store_true", help="add to the file if it already exists")
    group.add_argument("--overwrite", action="store_true", help="replace the file if it already exists")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="pubsub-replay", description="Record, inspect and replay Google Cloud Pub/Sub messages."
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    subparsers = parser.add_subparsers(dest="command", required=True)

    topics = subparsers.add_parser("topics", help="list the project's topics with their subscriptions")
    topics.add_argument("--project", type=filled, help="GCP project id (default: $GOOGLE_CLOUD_PROJECT)")
    topics.add_argument("--match", metavar="TEXT", help="only topics whose name contains TEXT")
    topics.add_argument(
        "--emulator", type=filled, metavar="HOST:PORT", help="use the Pub/Sub emulator at this address"
    )
    topics.set_defaults(func=commands.topics)

    tap = subparsers.add_parser(
        "tap",
        help="record a topic through a temporary subscription, without taking messages from its consumers",
    )
    tap.add_argument(
        "topic", nargs="?", type=filled, help="topic name or full path; omit to pick from a list"
    )
    tap.add_argument("--project", type=filled, help="GCP project id (default: $GOOGLE_CLOUD_PROJECT)")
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
        "--redact",
        action="extend",
        type=key_names,
        metavar="KEY[,KEY...]",
        help="mask these keys in attributes and payloads, however they are spelled (repeatable)",
    )
    tap.add_argument("--raw", action="store_true", help="store payloads as base64, byte for byte")
    tap.add_argument(
        "--emulator", type=filled, metavar="HOST:PORT", help="use the Pub/Sub emulator at this address"
    )
    tap.add_argument(
        "--region",
        type=filled,
        help="use this region's endpoint (default: the one the topic's storage policy enforces)",
    )
    tap.set_defaults(func=commands.tap)

    cleanup = subparsers.add_parser(
        "cleanup", help="delete subscriptions that tap left behind, e.g. after it was killed"
    )
    cleanup.add_argument("--project", type=filled, help="GCP project id (default: $GOOGLE_CLOUD_PROJECT)")
    cleanup.add_argument("--yes", action="store_true", help="delete without asking")
    cleanup.add_argument(
        "--emulator", type=filled, metavar="HOST:PORT", help="use the Pub/Sub emulator at this address"
    )
    cleanup.set_defaults(func=commands.cleanup)

    record = subparsers.add_parser("record", help="pull messages from a subscription into a JSONL file")
    record.add_argument("subscription", type=filled, help="subscription name or full path")
    record.add_argument("--project", type=filled, help="GCP project id (default: $GOOGLE_CLOUD_PROJECT)")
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
        "--redact",
        action="extend",
        type=key_names,
        metavar="KEY[,KEY...]",
        help="mask these keys in attributes and payloads, however they are spelled (repeatable)",
    )
    record.add_argument("--raw", action="store_true", help="store payloads as base64, byte for byte")
    record.add_argument(
        "--emulator", type=filled, metavar="HOST:PORT", help="use the Pub/Sub emulator at this address"
    )
    record.add_argument(
        "--region",
        type=filled,
        help="use this region's endpoint (default: the one the topic's storage policy enforces)",
    )
    record.set_defaults(func=commands.record)

    show = subparsers.add_parser("show", help="list the messages in a recording")
    show.add_argument("file", type=Path)
    show.add_argument("--width", type=positive_int, default=100, help="payload preview width")
    show.add_argument("--full", action="store_true", help="print whole payloads, JSON indented")
    show.add_argument("--select", type=filled, metavar="0,2-4,7-", help="show only these messages")
    _add_where_option(show)
    show.set_defaults(func=commands.show)

    replay = subparsers.add_parser("replay", help="send a recording to a topic or a push endpoint")
    replay.add_argument("file", type=Path)
    target = replay.add_mutually_exclusive_group(required=True)
    target.add_argument("--topic", type=filled, help="publish to this topic (name or full path)")
    target.add_argument("--push", type=filled, metavar="URL", help="POST push envelopes to this endpoint")
    replay.add_argument(
        "--project", type=filled, help="GCP project id for --topic (default: $GOOGLE_CLOUD_PROJECT)"
    )
    replay.add_argument(
        "--subscription", type=filled, metavar="NAME", help="subscription name in push envelopes"
    )
    replay.add_argument(
        "--select", type=filled, metavar="0,2-4,7-", help="replay only these messages (numbered as in `show`)"
    )
    _add_where_option(replay)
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
    replay.add_argument(
        "--emulator", type=filled, metavar="HOST:PORT", help="use the Pub/Sub emulator at this address"
    )
    replay.add_argument(
        "--region",
        type=filled,
        help="use this region's endpoint (default: the one the topic's storage policy enforces)",
    )
    replay.set_defaults(func=commands.replay)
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


def run() -> None:
    """The program. After a second Ctrl+C it does not wait for deliveries under way, as Python would."""
    code = main()
    if code == 130:
        for stream in (sys.stdout, sys.stderr):
            with suppress(AttributeError, OSError, ValueError):  # closed, or never open
                stream.flush()
        os._exit(
            code
        )  # one Ctrl+C has already waited for the answers to what was sent, a second one must not
    raise SystemExit(code)
