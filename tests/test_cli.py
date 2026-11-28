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
