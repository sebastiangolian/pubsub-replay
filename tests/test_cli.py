import base64
import json

from pubsub_replay.cli import main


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
    assert '[0] - key=k\n    {"a": 1}' in out
    assert "[1] -\n    hello" in out
    assert "2 message(s)" in out


def test_replay_dry_run_sends_nothing(tmp_path, capsys):
    file = write(
        tmp_path / "events.jsonl", {"encoding": "text", "data": "a"}, {"encoding": "text", "data": "b"}
    )

    assert main(["replay", file, "--topic", "projects/p/topics/t", "--dry-run", "--duplicate", "2"]) == 0

    assert capsys.readouterr().out.count("would send") == 4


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
    from pubsub_replay.cli import format_topics

    assert format_topics(topics_fixture(), numbered=True) == (
        "[1] course-events  (2 subscription(s))\n"
        "        course-worker  [pull]\n"
        "        course-push  [push -> https://api/push]\n"
        "[2] user-events  (0 subscription(s))"
    )


def test_choose_topic_by_number_after_filtering(capsys):
    from pubsub_replay.cli import choose_topic

    answers = iter(["user", "1"])
    chosen = choose_topic(topics_fixture(), ask=lambda prompt: next(answers))

    assert chosen.name == "projects/p/topics/user-events"
    # The second listing is the filtered one, renumbered from 1.
    assert capsys.readouterr().out.rstrip().endswith("[1] user-events  (0 subscription(s))")


def test_choose_topic_cancels_on_empty_answer():
    from pubsub_replay.cli import choose_topic

    assert choose_topic(topics_fixture(), ask=lambda prompt: "") is None


def test_choose_topic_without_a_terminal_fails_clearly():
    import pytest

    from pubsub_replay.cli import choose_topic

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
