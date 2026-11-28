import json

import pytest

from pubsub_replay.recording import (
    REDACTED,
    Event,
    encode_payload,
    iter_selected,
    read_recording,
    redact_event,
    write_recording,
)


@pytest.mark.parametrize(
    ("data", "encoding"),
    [
        (b'{"user": {"id": 7}, "tags": ["a"]}', "json"),
        (b"[1, 2, 3]", "json"),
        (b"plain text \xc5\xbc\xc3\xb3\xc5\x82w", "text"),
        (b" 1e2 ", "text"),  # a bare JSON scalar is kept as text so it round-trips exactly
        (b"\x00\xff\x10binary", "base64"),
        (b"", "text"),
    ],
)
def test_payload_round_trips_through_a_recording(tmp_path, data, encoding):
    path = tmp_path / "events.jsonl"
    event = Event(data, {"type": "x"}, "key-1", "123", "2026-11-28T10:00:00Z")

    write_recording(path, [event])

    assert json.loads(path.read_text())["encoding"] == encoding
    [loaded] = read_recording(path)
    if encoding == "json":
        assert json.loads(loaded.data) == json.loads(data)
    else:
        assert loaded.data == data
    assert (loaded.attributes, loaded.ordering_key, loaded.message_id, loaded.publish_time) == (
        {"type": "x"},
        "key-1",
        "123",
        "2026-11-28T10:00:00Z",
    )


def test_raw_keeps_json_byte_for_byte(tmp_path):
    path = tmp_path / "events.jsonl"
    data = b'{ "spaced" :  true }'

    write_recording(path, [Event(data)], raw=True)

    assert encode_payload(data, raw=True)[0] == "base64"
    assert read_recording(path)[0].data == data


def test_read_skips_blank_and_commented_lines(tmp_path):
    path = tmp_path / "events.jsonl"
    path.write_text(
        '{"encoding": "text", "data": "one"}\n'
        "\n"
        '// {"encoding": "text", "data": "disabled"}\n'
        '{"encoding": "json", "data": {"n": 2}}\n'
    )

    assert [e.data for e in read_recording(path)] == [b"one", b'{"n":2}']


def test_read_reports_the_broken_line(tmp_path):
    path = tmp_path / "events.jsonl"
    path.write_text('{"encoding": "text", "data": "ok"}\n{not json\n')

    with pytest.raises(ValueError, match=r"events.jsonl:2"):
        read_recording(path)


def test_hand_written_message_needs_only_data(tmp_path):
    path = tmp_path / "events.jsonl"
    path.write_text('{"encoding": "json", "data": {"course_id": "c1"}}\n')

    [event] = read_recording(path)

    assert (event.attributes, event.ordering_key, event.message_id) == ({}, "", "")


def test_redact_masks_nested_json_keys_and_attributes():
    event = Event(
        b'{"email": "a@b.pl", "user": {"name": "Ann", "id": 1}, "items": [{"email": "c@d.pl"}]}',
        {"email": "a@b.pl", "type": "signup"},
    )

    redacted = redact_event(event, {"email", "name"})

    assert json.loads(redacted.data) == {
        "email": REDACTED,
        "user": {"name": REDACTED, "id": 1},
        "items": [{"email": REDACTED}],
    }
    assert redacted.attributes == {"email": REDACTED, "type": "signup"}


def test_redact_leaves_non_json_payloads_untouched():
    event = Event(b"email=a@b.pl")

    assert redact_event(event, {"email"}).data == b"email=a@b.pl"


def test_selection_picks_indexes_and_ranges():
    events = [Event(str(i).encode()) for i in range(6)]

    assert [e.data for e in iter_selected(events, "0, 2-4")] == [b"0", b"2", b"3", b"4"]
    assert len(list(iter_selected(events, None))) == 6


def test_selection_out_of_range_fails():
    with pytest.raises(IndexError, match="out of range"):
        list(iter_selected([Event(b"a")], "1"))
