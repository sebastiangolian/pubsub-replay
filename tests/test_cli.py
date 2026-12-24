import argparse
import base64
import json
import signal
import socket
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta

import pytest

from pubsub_replay import connection, publish, pubsub
from pubsub_replay.cli import main, moment, run
from pubsub_replay.commands import _path, _use_region, cleanup
from pubsub_replay.recording import Event, read_recording, write_recording
from pubsub_replay.redaction import REDACTED
from pubsub_replay.schemas import Schema


def write(path, *records):
    path.write_text("".join(json.dumps(r) + "\n" for r in records))
    return str(path)


def test_show_lists_messages(tmp_path, capsys):
    file = write(
        tmp_path / "events.jsonl",
        {"message_id": "1", "ordering_key": "k", "encoding": "json", "data": {"a": 1}},
        {"encoding": "text", "data": "hello"},
    )

    assert main(["show", file]) == 0

    out = capsys.readouterr().out
    assert '[0] - id=1 key=k\n    {"a": 1}' in out
    assert "[1] -\n    hello" in out
    assert "2 message(s)" in out


def test_replay_dry_run_sends_nothing(tmp_path, capsys):
    file = write(
        tmp_path / "events.jsonl", {"encoding": "text", "data": "a"}, {"encoding": "text", "data": "b"}
    )

    assert main(["replay", file, "--topic", "projects/p/topics/t", "--dry-run", "--duplicate", "2"]) == 0

    assert capsys.readouterr().out.count("would send") == 4


def test_replay_dry_run_to_a_topic_names_the_attributes_it_leaves_out(tmp_path, capsys):
    file = write(
        tmp_path / "events.jsonl",
        {"attributes": {"event": "x", "googclient_schemaname": "s"}, "encoding": "text", "data": "a"},
    )

    assert main(["replay", file, "--topic", "projects/p/topics/t", "--dry-run"]) == 0
    assert "(leaving out reserved attributes: googclient_schemaname)" in capsys.readouterr().out

    assert main(["replay", file, "--push", "http://localhost:1/push", "--dry-run"]) == 0
    assert "reserved" not in capsys.readouterr().out


def test_replay_to_push_endpoint(tmp_path, push_endpoint, capsys):
    file = write(
        tmp_path / "events.jsonl",
        {"message_id": "1", "encoding": "text", "data": "first"},
        {"message_id": "2", "encoding": "text", "data": "second"},
        {"message_id": "3", "encoding": "text", "data": "third"},
    )

    code = main(
        [
            "replay",
            file,
            "--push",
            push_endpoint.url,
            "--select",
            "1-2",
            "--subscription",
            "projects/p/subscriptions/s",
        ]
    )

    assert code == 0
    assert [base64.b64decode(r["message"]["data"]) for r in push_endpoint.requests] == [b"second", b"third"]
    assert {r["subscription"] for r in push_endpoint.requests} == {"projects/p/subscriptions/s"}
    assert "[2/2] 3: HTTP 204 (ack)" in capsys.readouterr().out


def test_errors_are_reported_without_a_traceback(tmp_path, capsys):
    assert main(["show", str(tmp_path / "missing.jsonl")]) == 1
    assert capsys.readouterr().err.startswith("error:")


def topics_fixture():
    from pubsub_replay.pubsub import SubscriptionInfo, TopicInfo

    return [
        TopicInfo(
            "projects/p/topics/course-events",
            [
                SubscriptionInfo("projects/p/subscriptions/course-worker", "pull"),
                SubscriptionInfo("projects/p/subscriptions/course-push", "push", "https://api/push"),
            ],
        ),
        TopicInfo("projects/p/topics/user-events"),
    ]


def test_format_topics_shows_subscriptions_and_their_kind():
    from pubsub_replay.commands import format_topics

    assert format_topics(topics_fixture(), numbered=True) == (
        "[1] course-events  (2 subscription(s))\n"
        "        course-worker  [pull]\n"
        "        course-push  [push -> https://api/push]\n"
        "[2] user-events  (0 subscription(s))"
    )


def test_choose_topic_by_number_after_filtering(capsys):
    from pubsub_replay.commands import choose_topic

    answers = iter(["user", "1"])
    chosen = choose_topic(topics_fixture(), ask=lambda prompt: next(answers))

    assert chosen.name == "projects/p/topics/user-events"
    # The second listing is the filtered one, renumbered from 1.
    assert capsys.readouterr().out.rstrip().endswith("[1] user-events  (0 subscription(s))")


def test_choose_topic_cancels_on_empty_answer():
    from pubsub_replay.commands import choose_topic

    assert choose_topic(topics_fixture(), ask=lambda prompt: "") is None


def test_choose_topic_without_a_terminal_fails_clearly():
    import pytest

    from pubsub_replay.commands import choose_topic

    def no_input(prompt):
        raise EOFError

    with pytest.raises(ValueError, match="pass TOPIC"):
        choose_topic(topics_fixture(), ask=no_input)


def test_tap_subscription_name_is_unique_and_valid():
    import re

    from pubsub_replay.pubsub import tap_subscription_name

    first = tap_subscription_name("projects/p/topics/course events!")
    second = tap_subscription_name("projects/p/topics/course events!")

    assert first != second
    assert re.fullmatch(r"projects/p/subscriptions/pubsub-replay-tap-course-events--[0-9a-f]{6}", first)


@pytest.fixture
def detected_regions(monkeypatch):
    asked = []
    monkeypatch.setattr(connection, "_api_endpoint", None)
    monkeypatch.delenv("PUBSUB_EMULATOR_HOST", raising=False)
    monkeypatch.setattr(connection, "required_region", lambda topic: asked.append(topic) or "europe-west3")
    return asked


def test_region_is_detected_from_the_topic(detected_regions, capsys):
    _use_region(argparse.Namespace(region=None), "projects/p/topics/orders")

    assert detected_regions == ["projects/p/topics/orders"]
    assert connection._api_endpoint == "europe-west3-pubsub.googleapis.com:443"
    assert "orders only accepts publish and pull in europe-west3" in capsys.readouterr().out


def test_region_option_wins_over_detection(detected_regions):
    _use_region(argparse.Namespace(region="europe-west1"), "projects/p/topics/orders")

    assert detected_regions == []
    assert connection._api_endpoint == "europe-west1-pubsub.googleapis.com:443"


def test_region_is_not_detected_against_the_emulator(detected_regions, monkeypatch):
    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", "localhost:8085")

    _use_region(argparse.Namespace(region=None), "projects/p/topics/orders")

    assert detected_regions == []
    assert connection._api_endpoint is None


@pytest.fixture
def tap_leftovers(monkeypatch):
    deleted = []
    names = ["projects/p/subscriptions/pubsub-replay-tap-orders-1a2b3c"]
    taps = [pubsub.TapSubscription(names[0], datetime.now(UTC) - timedelta(minutes=95))]
    monkeypatch.setattr(connection, "connect", lambda emulator: None)
    monkeypatch.setattr(pubsub, "list_tap_subscriptions", lambda project: taps)
    monkeypatch.setattr(pubsub, "delete_subscriptions", deleted.extend)
    return names, deleted


@pytest.mark.parametrize(("answer", "code", "deletes"), [("y", 0, True), ("", 1, False), ("no", 1, False)])
def test_cleanup_deletes_tap_subscriptions_only_when_confirmed(tap_leftovers, answer, code, deletes):
    names, deleted = tap_leftovers
    args = argparse.Namespace(project="p", yes=False, emulator=None)

    assert cleanup(args, ask=lambda prompt: answer) == code
    assert deleted == (names if deletes else [])


def test_cleanup_with_yes_does_not_ask(tap_leftovers, capsys):
    names, deleted = tap_leftovers

    assert main(["cleanup", "--project", "p", "--yes"]) == 0
    assert deleted == names
    assert f"{names[0]}  (started 1 h 35 min ago)" in capsys.readouterr().out


def test_cleanup_without_a_terminal_needs_yes(tap_leftovers, capsys):
    def no_input(prompt):
        raise EOFError

    with pytest.raises(ValueError, match="pass --yes"):
        cleanup(argparse.Namespace(project="p", yes=False, emulator=None), ask=no_input)
    assert tap_leftovers[1] == []


@pytest.fixture
def pulled(monkeypatch):
    """Replace the Pub/Sub side of ``record`` with a list of events (or an exception to raise)."""
    events = []

    def pull(subscription, **options):
        for event in events:
            if isinstance(event, Exception):
                raise event
            yield event

    monkeypatch.setenv("PUBSUB_EMULATOR_HOST", "localhost:1")
    monkeypatch.setattr(connection, "connect", lambda emulator: None)
    monkeypatch.setattr(connection, "subscription_topic", lambda subscription: None)
    monkeypatch.setattr(pubsub, "pull_events", pull)
    return events


def test_record_does_not_replace_a_recording_unless_told_to(tmp_path, pulled, capsys):
    pulled.append(Event(b"new"))
    out = tmp_path / "events.jsonl"
    out.write_text('{"data": "old"}\n')

    assert main(["record", "projects/p/subscriptions/s", "-o", str(out)]) == 1
    assert "--append or --overwrite" in capsys.readouterr().err
    assert [e.data for e in read_recording(out)] == [b"old"]

    assert main(["record", "projects/p/subscriptions/s", "-o", str(out), "--append"]) == 0
    assert [e.data for e in read_recording(out)] == [b"old", b"new"]

    assert main(["record", "projects/p/subscriptions/s", "-o", str(out), "--overwrite"]) == 0
    assert [e.data for e in read_recording(out)] == [b"new"]


def test_record_that_fails_keeps_the_file_even_with_overwrite(tmp_path, pulled):
    pulled.append(ValueError("no such subscription"))
    out = tmp_path / "events.jsonl"
    out.write_text('{"data": "old"}\n')

    assert main(["record", "projects/p/subscriptions/s", "-o", str(out), "--overwrite"]) == 1
    assert [e.data for e in read_recording(out)] == [b"old"]


def test_record_without_messages_says_so(tmp_path, pulled, capsys):
    out = tmp_path / "events.jsonl"

    assert main(["record", "projects/p/subscriptions/s", "-o", str(out)]) == 0

    assert "No messages came" in capsys.readouterr().out
    assert not out.exists()


def test_record_warns_when_redact_cannot_read_a_payload(tmp_path, pulled, capsys):
    pulled.extend([Event(b'{"email": "a@b.pl"}'), Event(b"\x0a\xffa@b.pl")])
    out = tmp_path / "events.jsonl"

    assert main(["record", "projects/p/subscriptions/s", "-o", str(out), "--redact", "email"]) == 0

    assert "1 message(s) have a payload that --redact cannot read" in capsys.readouterr().err


@pytest.mark.parametrize("option", [["--duplicate", "0"], ["--delay", "-1"], ["--delay", "nan"]])
def test_numbers_that_make_no_sense_are_refused(option, capsys):
    with pytest.raises(SystemExit):
        main(["replay", "events.jsonl", "--topic", "projects/p/topics/t", *option])
    assert "must be" in capsys.readouterr().err


def test_show_into_a_closed_pipe_ends_quietly(tmp_path):
    file = write(tmp_path / "events.jsonl", *[{"data": "x" * 90}] * 5000)
    command = [sys.executable, "-m", "pubsub_replay", "show", file]

    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE) as process:
        process.stdout.readline()
        process.stdout.close()
        assert process.stderr.read() == b""


@pytest.mark.parametrize(
    ("name", "path"),
    [
        ("orders", "projects/p/topics/orders"),
        ("projects/other/topics/orders", "projects/other/topics/orders"),
    ],
)
def test_topics_can_be_named_or_given_by_path(name, path):
    assert _path(argparse.Namespace(project="p"), "topics", name) == path


def test_a_path_of_the_wrong_kind_is_refused():
    with pytest.raises(ValueError, match="projects/<project>/topics/<name>"):
        _path(argparse.Namespace(project="p"), "topics", "projects/p/subscriptions/s")


def test_a_replay_that_stops_half_way_says_how_far_it_got(tmp_path, monkeypatch, capsys):
    def send_all(self, plan, *, delay, report):
        report(0, plan[0], "published as 1")
        raise ConnectionError("gone")

    monkeypatch.setattr(connection, "connect", lambda emulator: None)
    monkeypatch.setattr(connection, "required_region", lambda topic: None)
    monkeypatch.setattr(publish.TopicPublisher, "__init__", lambda self, topic: None)
    monkeypatch.setattr(publish.TopicPublisher, "send_all", send_all)
    file = write(tmp_path / "events.jsonl", {"data": "a"}, {"data": "b"})

    assert main(["replay", file, "--topic", "projects/p/topics/t"]) == 1

    assert capsys.readouterr().err == "Stopped after 1 of 2 message(s).\nerror: gone\n"


FAST = ["--min-backoff", "0.01"]


def test_replay_to_push_retries_and_sums_up(tmp_path, push_endpoint, capsys):
    push_endpoint.statuses = [500, 204, 204]
    file = write(
        tmp_path / "events.jsonl", {"message_id": "1", "data": "a"}, {"message_id": "2", "data": "b"}
    )

    assert main(["replay", file, "--push", push_endpoint.url, "--attempts", "3", *FAST]) == 0

    out = capsys.readouterr().out
    assert "[1/2] 1: HTTP 500 (nack), attempt 1 of 3, next in 0.01 s" in out
    assert "[1/2] 1: HTTP 204 (ack), attempt 2 of 3" in out
    assert "2 message(s): 2 acked, 0 not acked; 3 delivery attempt(s)" in out
    assert [r["deliveryAttempt"] for r in push_endpoint.requests] == [1, 1, 2]


def test_replay_to_push_fails_and_keeps_what_was_not_acked(tmp_path, push_endpoint, capsys):
    push_endpoint.status = 500
    file = write(tmp_path / "events.jsonl", {"message_id": "1", "data": {"n": 1}, "attributes": {"a": "b"}})
    dead = tmp_path / "dead.jsonl"
    command = ["replay", file, "--push", push_endpoint.url, "--duplicate", "2", "--dead-letter", str(dead)]

    assert main(command) == 1

    assert "2 message(s): 0 acked, 2 not acked" in capsys.readouterr().out
    assert read_recording(dead) == read_recording(tmp_path / "events.jsonl")

    assert main(command) == 1
    assert "already exists" in capsys.readouterr().err
    assert len(push_endpoint.requests) == 2


def test_duplicates_of_a_hand_written_message_share_its_id(tmp_path, push_endpoint):
    file = write(tmp_path / "events.jsonl", {"data": "a"}, {"data": "b"})

    assert main(["replay", file, "--push", push_endpoint.url, "--duplicate", "2"]) == 0

    ids = [r["message"]["messageId"] for r in push_endpoint.requests]
    assert ids[0] == ids[1] != ids[2] == ids[3]


def test_push_options_do_not_go_with_a_topic(tmp_path, capsys):
    file = write(tmp_path / "events.jsonl", {"data": "a"})

    assert (
        main(["replay", file, "--topic", "projects/p/topics/t", "--attempts", "3", "--concurrency", "2"]) == 1
    )

    assert "--attempts, --concurrency works only with --push" in capsys.readouterr().err


def test_replay_to_push_stops_at_once_when_nothing_listens(tmp_path, capsys):
    file = write(tmp_path / "events.jsonl", {"data": "a"})
    with socket.create_server(("127.0.0.1", 0)) as server:
        port = server.getsockname()[1]

    assert main(["replay", file, "--push", f"http://127.0.0.1:{port}/push"]) == 1

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "cannot connect" in captured.err


def test_dead_letters_keep_the_order_of_the_recording(tmp_path, push_endpoint):
    push_endpoint.status = 500
    records = [{"message_id": str(i), "ordering_key": "k" if i < 3 else "", "data": str(i)} for i in range(6)]
    file = write(tmp_path / "events.jsonl", *records)
    dead = tmp_path / "dead.jsonl"

    main(["replay", file, "--push", push_endpoint.url, "--concurrency", "4", "--dead-letter", str(dead)])

    assert [e.message_id for e in read_recording(dead)] == ["0", "1", "2", "3", "4", "5"]


def test_record_decodes_and_redacts_a_payload_with_a_schema(tmp_path, pulled, monkeypatch, capsys):
    definition = 'syntax = "proto3"; message Login { string user_id = 1; string email = 2; }'
    monkeypatch.setattr(pubsub, "fetch_schema", lambda name: Schema(name, "protobuf", definition))
    attributes = {
        "googclient_schemaname": "projects/p/schemas/login",
        "googclient_schemarevisionid": "r1",
        "googclient_schemaencoding": "BINARY",
    }
    pulled.append(Event(b"\x0a\x02u1\x12\x06a@b.pl", attributes, message_id="1"))
    out = tmp_path / "events.jsonl"

    assert main(["record", "projects/p/subscriptions/s", "-o", str(out), "--redact", "email"]) == 0

    schema, message = [json.loads(line) for line in out.read_text().splitlines()]
    assert schema == {"schema": "projects/p/schemas/login@r1", "type": "protobuf", "definition": definition}
    assert message["encoding"] == "protobuf"
    assert message["schema"] == "projects/p/schemas/login@r1"
    assert message["data"] == {"user_id": "u1", "email": "***REDACTED***"}
    assert capsys.readouterr().err == ""

    assert main(["show", str(out)]) == 0
    assert '{"user_id": "u1", "email": "***REDACTED***"}\n1 message(s)' in capsys.readouterr().out


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("90s", timedelta(seconds=90)),
        ("15m", timedelta(minutes=15)),
        ("2h", timedelta(hours=2)),
        ("1d", timedelta(days=1)),
    ],
)
def test_moment_reads_how_long_ago(text, expected):
    assert abs(datetime.now(UTC) - moment(text) - expected) < timedelta(seconds=5)


def test_moment_reads_a_time():
    assert moment("2026-01-31T12:00:00+02:00") == datetime(2026, 1, 31, 10, tzinfo=UTC)
    assert moment("2026-01-31T12:00") == datetime(2026, 1, 31, 12).astimezone(UTC)


@pytest.mark.parametrize("text", ["soon", "5", "5w", "2999-01-01T00:00", "99999999999d"])
def test_moment_refuses_what_is_not_in_the_past(text):
    with pytest.raises(argparse.ArgumentTypeError):
        moment(text)


def test_replay_with_set_changes_what_is_sent(tmp_path, push_endpoint):
    file = write(tmp_path / "events.jsonl", {"message_id": "1", "data": {"user": {"id": 1}}})

    command = [
        "replay",
        file,
        "--push",
        push_endpoint.url,
        "--set",
        "data.user.id=7",
        "--set",
        "attributes.a=b",
    ]
    assert main([*command, "--set", "message_id="]) == 0

    [request] = push_endpoint.requests
    assert json.loads(base64.b64decode(request["message"]["data"])) == {"user": {"id": 7}}
    assert request["message"]["attributes"] == {"a": "b"}
    assert request["message"]["messageId"] not in ("", "1")


def test_show_picks_messages_and_prints_them_whole(tmp_path, capsys):
    file = write(
        tmp_path / "events.jsonl",
        {"data": "skipped"},
        {"message_id": "7", "data": {"a": ["x" * 200]}},
        {"data": "a\nb"},
    )

    assert main(["show", file, "--select", "1-", "--full"]) == 0

    out = capsys.readouterr().out
    assert "skipped" not in out
    assert '[1] - id=7\n    {\n      "a": [\n        "' + "x" * 200 + '"\n      ]\n    }\n' in out
    assert "[2] -\n    a\n    b\n2 of 3 message(s)\n" in out


@pytest.mark.parametrize("options", [[], ["--full"]])
def test_show_does_not_pass_control_characters_to_the_terminal(tmp_path, capsys, options):
    evil = "\x1b]0;title\x07\u202e"
    file = write(
        tmp_path / "events.jsonl",
        {"message_id": evil, "ordering_key": evil, "attributes": {evil: evil}, "data": evil},
        {"data": {evil: evil}},
    )

    assert main(["show", file, *options]) == 0

    out = capsys.readouterr().out
    assert not {"\x1b", "\x07", "\u202e"} & set(out)
    assert "\\x1b]0;title\\x07\\u202e" in out


def test_dead_letters_keep_different_messages_with_one_id(tmp_path, push_endpoint):
    push_endpoint.status = 500
    file = write(tmp_path / "events.jsonl", *[{"message_id": "same", "data": str(i)} for i in range(3)])
    dead = tmp_path / "dead.jsonl"

    main(["replay", file, "--push", push_endpoint.url, "--duplicate", "2", "--dead-letter", str(dead)])

    assert [e.data for e in read_recording(dead)] == [b"0", b"1", b"2"]


def test_dead_letters_after_ctrl_c_hold_everything_not_acked(tmp_path, push_endpoint):
    push_endpoint.statuses = [204]
    push_endpoint.status = 500
    file = write(tmp_path / "events.jsonl", *[{"data": str(i)} for i in range(3)])
    dead = tmp_path / "dead.jsonl"
    command = [sys.executable, "-u", "-m", "pubsub_replay", "replay", file, "--push", push_endpoint.url]
    signal.signal(signal.SIGINT, signal.default_int_handler)  # see tap_process in test_emulator

    process = subprocess.Popen(
        [*command, "--attempts", "5", "--min-backoff", "60", "--dead-letter", str(dead)],
        stdout=subprocess.PIPE,
        text=True,
    )
    for _ in range(3):
        process.stdout.readline()
    process.send_signal(signal.SIGINT)
    output, _ = process.communicate(timeout=20)

    assert process.returncode == 130
    assert "3 message(s): 1 acked, 0 not acked, 2 unfinished" in output
    assert [e.data for e in read_recording(dead)] == [b"1", b"2"]


def test_a_short_maximum_backoff_needs_no_minimum(tmp_path, push_endpoint):
    push_endpoint.statuses = [500]
    file = write(tmp_path / "events.jsonl", {"data": "a"})

    assert (
        main(["replay", file, "--push", push_endpoint.url, "--attempts", "2", "--max-backoff", "0.01"]) == 0
    )


@pytest.mark.parametrize("option", ["--emulator", "--push", "--topic", "--select", "--region", "--project"])
def test_an_empty_option_is_refused(option, capsys):
    target = [] if option in ("--push", "--topic") else ["--topic", "projects/p/topics/t"]

    with pytest.raises(SystemExit):
        main(["replay", "events.jsonl", *target, option, ""])

    assert f"{option}: must not be empty" in capsys.readouterr().err


def test_match_looks_at_the_name_and_not_at_the_project(monkeypatch, capsys):
    topics = [
        pubsub.TopicInfo("projects/my-dev/topics/orders"),
        pubsub.TopicInfo("projects/my-dev/topics/dev-users"),
    ]
    monkeypatch.setattr(connection, "connect", lambda emulator: None)
    monkeypatch.setattr(pubsub, "list_topics", lambda project: topics)

    assert main(["topics", "--project", "my-dev", "--match", "DEV"]) == 0

    out = capsys.readouterr().out
    assert "dev-users" in out and "orders" not in out


def test_dead_letters_keep_the_exact_bytes(tmp_path, push_endpoint):
    push_endpoint.status = 500
    payload = b'{"b": 1.10}'
    file = write(
        tmp_path / "events.jsonl", {"encoding": "base64", "data": base64.b64encode(payload).decode()}
    )
    dead = tmp_path / "dead.jsonl"

    main(["replay", file, "--push", push_endpoint.url, "--dead-letter", str(dead)])

    assert read_recording(dead)[0].data == payload


def test_redact_takes_several_keys_and_warns_about_one_that_never_came_up(tmp_path, pulled, capsys):
    pulled.append(Event(b'{"email": "a@b.pl", "phone": "123", "n": 1}', message_id="1"))
    out = tmp_path / "events.jsonl"

    options = ["--redact", "email, Phone", "--redact", "adress"]
    assert main(["record", "projects/p/subscriptions/s", "-o", str(out), *options]) == 0

    assert json.loads(out.read_text())["data"] == {"email": REDACTED, "phone": REDACTED, "n": 1}
    assert "nothing was masked for --redact adress: no message had it as a key" in capsys.readouterr().err


@pytest.mark.parametrize("keys", ["", "email,"])
def test_an_empty_key_to_redact_is_an_error(tmp_path, keys, capsys):
    with pytest.raises(SystemExit):
        main(["record", "s", "--project", "p", "-o", str(tmp_path / "x"), "--redact", keys])

    assert "must not be empty" in capsys.readouterr().err


def test_show_and_replay_pick_messages_by_a_value(tmp_path, capsys):
    path = tmp_path / "events.jsonl"
    write_recording(
        path, [Event(b'{"n": %d}' % (i % 3), {"event": "ab"[i % 2]}, "", str(i)) for i in range(6)]
    )
    where = ["--where", "attributes.event=b", "--where", "data.n=0"]

    assert main(["show", str(path), *where]) == 0
    out = capsys.readouterr().out
    assert out.startswith("[3] ") and out.endswith("1 of 6 message(s)\n")

    assert main(["replay", str(path), "--push", "http://x", "--dry-run", *where, "--set", "data.n=9"]) == 0
    assert capsys.readouterr().out == '[1/1] 3: would send {"n": 9}\n'


def test_a_second_ctrl_c_does_not_wait_for_the_consumer(tmp_path):
    file = write(tmp_path / "events.jsonl", {"data": "a"}, {"data": "b"})
    dead = tmp_path / "dead.jsonl"
    signal.signal(signal.SIGINT, signal.default_int_handler)  # see tap_process in test_emulator

    with socket.create_server(("127.0.0.1", 0)) as silent:
        url = f"http://127.0.0.1:{silent.getsockname()[1]}"
        options = ["--concurrency", "2", "--ack-deadline", "30", "--dead-letter", str(dead)]
        process = subprocess.Popen(
            [sys.executable, "-m", "pubsub_replay", "replay", file, "--push", url, *options],
            stdout=subprocess.PIPE,
            text=True,
        )
        # The check that something listens, and two deliveries, which stay open as long as they are held here.
        connections = [silent.accept()[0] for _ in range(3)]
        time.sleep(0.5)
        process.send_signal(signal.SIGINT)
        time.sleep(0.5)
        assert process.poll() is None  # waits for the answers
        process.send_signal(signal.SIGINT)
        output, _ = process.communicate(timeout=10)
        for opened in connections:
            opened.close()

    assert process.returncode == 130
    assert "2 message(s): 0 acked, 0 not acked, 2 unfinished" in output
    assert [e.data for e in read_recording(dead)] == [b"a", b"b"]


def test_the_exit_code_after_ctrl_c_does_not_depend_on_an_open_stdout(monkeypatch):
    codes = []
    monkeypatch.setattr("pubsub_replay.cli.main", lambda: 130)
    monkeypatch.setattr("os._exit", lambda code: codes.append(code))
    monkeypatch.setattr(sys, "stdout", None)

    with pytest.raises(SystemExit):  # goes on here only because _exit was replaced
        run()

    assert codes == [130]
