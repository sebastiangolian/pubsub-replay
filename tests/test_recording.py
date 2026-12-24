import json

import pytest

from pubsub_replay.recording import (
    REDACTED,
    Event,
    check_output,
    encode_payload,
    preview,
    read_recording,
    redact_event,
    selected_indexes,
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

    assert list(selected_indexes(events, "0, 2-4")) == [0, 2, 3, 4]
    assert len(list(selected_indexes(events, None))) == 6


def test_selection_out_of_range_fails():
    with pytest.raises(IndexError, match="message 1 does not exist"):
        list(selected_indexes([Event(b"a")], "1"))


@pytest.mark.parametrize(
    "data",
    [
        b'{"price": 0.12345678901234567890}',
        b'{"big": 1e999}',
        b'{"nan": NaN}',
        b'{"id": 12e34567890123456789012}',
        b'{"a": 1, "a": 2}',
        b'{"half": "\\ud800"}',
        b"[" * 100_000,
    ],
)
def test_json_that_python_would_change_is_kept_as_text(tmp_path, data):
    path = tmp_path / "events.jsonl"

    write_recording(path, [Event(data)])

    assert json.loads(path.read_text())["encoding"] == "text"
    assert read_recording(path)[0].data == data


@pytest.mark.parametrize(
    "data", [b'{"n": 1.10, "big": 12345678901234567890}', b'{"s": "\\u00f3 \\ud83d\\ude00"}']
)
def test_ordinary_json_stays_editable(tmp_path, data):
    path = tmp_path / "events.jsonl"

    write_recording(path, [Event(data)])

    assert json.loads(path.read_text())["encoding"] == "json"
    assert json.loads(read_recording(path)[0].data) == json.loads(data)


@pytest.mark.parametrize(
    ("line", "error"),
    [
        ("[1, 2]", "expected a JSON object"),
        ('{"encoding": "text"}', '"data" is missing'),
        ('{"encoding": "base64", "data": "@@@"}', "not valid base64"),
        ('{"encoding": "base64", "data": "YQ"}', "not valid base64"),
        ('{"encoding": "text", "data": {"a": 1}}', "must be a string"),
        ('{"encoding": "yaml", "data": "a"}', "unknown \"encoding\": 'yaml'"),
        ('{"data": "a", "atributes": {}}', "unknown field\\(s\\): atributes"),
        ('{"data": "a", "attributes": ["x"]}', '"attributes" must be an object'),
        ('{"data": "a", "attributes": {"x": null}}', 'attribute "x" must be a string'),
        ('{"data": "a", "ordering_key": {}}', '"ordering_key" must be a string'),
    ],
)
def test_mistakes_in_a_hand_written_line_are_reported(tmp_path, line, error):
    path = tmp_path / "events.jsonl"
    path.write_text(line + "\n")

    with pytest.raises(ValueError, match=f"events.jsonl:1: .*{error}"):
        read_recording(path)


def test_a_file_that_is_not_text_is_reported(tmp_path):
    path = tmp_path / "events.jsonl"
    path.write_bytes(b"\xff\xfe")

    with pytest.raises(ValueError, match="not UTF-8"):
        read_recording(path)


def test_hand_written_line_can_leave_out_the_encoding_and_use_bare_values(tmp_path):
    path = tmp_path / "events.jsonl"
    path.write_text(
        '{"data": {"n": 1}}\n{"data": "hi", "message_id": 5, "ordering_key": null, '
        '"attributes": {"on": true}}\n'
    )

    assert read_recording(path) == [Event(b'{"n":1}'), Event(b"hi", {"on": "true"}, "", "5")]


def failing_pull(*events):
    yield from events
    raise ValueError("pull failed")


def test_a_pull_that_fails_or_finds_nothing_keeps_the_existing_file(tmp_path):
    path = tmp_path / "events.jsonl"
    path.write_text("precious\n")

    with pytest.raises(ValueError, match="pull failed"):
        write_recording(path, failing_pull())
    assert write_recording(path, []) == 0

    assert path.read_text() == "precious\n"


def test_messages_recorded_before_a_failure_are_kept(tmp_path):
    path = tmp_path / "events.jsonl"

    with pytest.raises(ValueError, match="pull failed"):
        write_recording(path, failing_pull(Event(b"one")))

    assert [e.data for e in read_recording(path)] == [b"one"]


@pytest.mark.parametrize("ending", ["", "\n"])
def test_append_adds_after_the_last_line(tmp_path, ending):
    path = tmp_path / "events.jsonl"
    path.write_text('{"data": "one"}' + ending)

    write_recording(path, [Event(b"two")], append=True)

    assert [e.data for e in read_recording(path)] == [b"one", b"two"]


def test_check_output_guards_an_existing_recording(tmp_path):
    path = tmp_path / "events.jsonl"
    check_output(path)
    path.touch()
    check_output(path)
    path.write_text("precious\n")

    with pytest.raises(ValueError, match="--append or --overwrite"):
        check_output(path)
    check_output(path, append=True)
    check_output(path, overwrite=True)
    with pytest.raises(ValueError, match="does not exist"):
        check_output(tmp_path / "missing" / "events.jsonl")
    with pytest.raises(ValueError, match="is a directory"):
        check_output(tmp_path)


def test_redact_keeps_the_exact_bytes_when_there_is_nothing_to_mask():
    event = Event(b'{ "spaced" :  0.12345678901234567890 }')

    assert redact_event(event, {"email"}) == event


def test_redact_reaches_into_json_that_is_stored_as_text():
    event = Event(b'{"email": "a@b.pl", "price": 0.12345678901234567890}')

    assert b"a@b.pl" not in redact_event(event, {"email"}).data


@pytest.mark.parametrize(
    ("data", "is_read"),
    [
        (b'{"a": 1}', True),
        (b"", True),
        (b"email=a@b.pl", False),
        (b"\x0a\xff", False),
        (b"[" * 5000 + b"]" * 5000, False),
    ],
)
def test_redact_tells_which_payloads_it_did_not_read(data, is_read):
    unread = []

    assert redact_event(Event(data), {"email"}, unread.append) == Event(data)
    assert unread == ([] if is_read else [Event(data)])


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        # a repeated key: the first one is as readable in the file as the last
        (b'{"u":{"email":"s@x.pl"},"u":{"id":1}}', b'{"u":{"email":"***REDACTED***"},"u":{"id":1}}'),
        (b'{"email":"s@x.pl","email":"t@x.pl"}', b'{"email":"***REDACTED***","email":"***REDACTED***"}'),
        # everything else stays as written
        (
            b'{"n":12345678901234567.89,"big":1e400,"x":NaN,"i":1E2,"s":"\\ud800","email":1}',
            b'{"n":12345678901234567.89,"big":1e400,"x":NaN,"i":1E2,"s":"\\ud800","email":"***REDACTED***"}',
        ),
    ],
)
def test_redact_misses_nothing_and_changes_nothing_else(data, expected):
    assert redact_event(Event(data), {"email"}).data == expected


def test_selection_can_run_to_the_end():
    events = [Event(str(i).encode()) for i in range(5)]

    assert list(selected_indexes(events, "0,3-")) == [0, 3, 4]


@pytest.mark.parametrize(
    ("selection", "error"), [("abc", "cannot read"), ("-1", "cannot read"), ("2-0", "backwards")]
)
def test_a_selection_that_makes_no_sense_fails(selection, error):
    with pytest.raises(ValueError, match=error):
        list(selected_indexes([Event(b"a")] * 3, selection))


def test_an_event_is_reported_only_once_it_is_in_the_file(tmp_path):
    path = tmp_path / "events.jsonl"
    seen = []

    write_recording(
        path, [Event(b"a"), Event(b"b")], written=lambda e: seen.append(len(read_recording(path)))
    )

    assert seen == [1, 2]


@pytest.mark.parametrize("key", ["user_email", "userEmail", "User-Email"])
def test_redact_knows_every_spelling_of_a_key(key):
    event = Event(
        b'{"userEmail":"a","user_email":"b","USER_EMAIL":"c","email":"d"}', {"user-email": "e", "x": "f"}
    )

    redacted = redact_event(event, {key})

    assert json.loads(redacted.data) == {
        "userEmail": REDACTED,
        "user_email": REDACTED,
        "USER_EMAIL": REDACTED,
        "email": "d",
    }
    assert redacted.attributes == {"user-email": REDACTED, "x": "f"}


def test_redact_reaches_into_json_inside_a_string():
    inner = json.dumps({"email": "a@b.pl", "n": 1})
    event = Event(
        json.dumps({"body": inner, "list": [json.dumps([inner])], "note": "{not json"}).encode(),
        {"raw": inner},
    )

    redacted = redact_event(event, {"email"})

    assert b"a@b.pl" not in redacted.data
    assert "a@b.pl" not in redacted.attributes["raw"]
    value = json.loads(redacted.data)
    assert json.loads(value["body"]) == {"email": REDACTED, "n": 1}
    assert value["note"] == "{not json"


def test_exact_keeps_the_bytes_that_json_would_change(tmp_path):
    path = tmp_path / "events.jsonl"
    spaced, plain = b'{"b": 1.10,  "a": "\\u00e9"}', b'{"b":1.1}'

    write_recording(path, [Event(spaced), Event(plain)], exact=True)

    assert [json.loads(line)["encoding"] for line in path.read_text().splitlines()] == ["base64", "json"]
    assert [event.data for event in read_recording(path)] == [spaced, plain]


@pytest.mark.parametrize("times", [1, 2, 3])
def test_redact_reaches_into_json_encoded_several_times(times):
    text = json.dumps({"email": "a@b.pl"})
    for _ in range(times):
        text = json.dumps(text)
    unread = []

    alone = redact_event(Event(text.encode()), {"email"}, unread.append)
    inside = redact_event(Event(json.dumps({"body": text}).encode()), {"email"}, unread.append)

    assert b"a@b.pl" not in alone.data + inside.data
    assert REDACTED.encode() in alone.data and REDACTED.encode() in inside.data
    assert unread == []


def test_redact_reads_json_in_a_string_with_an_unpaired_surrogate():
    event = Event(rb'{"note": "{\"email\": \"SECRET\", \"t\": \"\ud83d\"}"}')

    redacted = redact_event(event, {"email"})

    assert json.loads(json.loads(redacted.data)["note"]) == {"email": "***REDACTED***", "t": "\ud83d"}


def test_a_schema_that_is_not_a_name_is_a_mistake_in_the_line(tmp_path):
    path = tmp_path / "events.jsonl"
    path.write_text('{"data": "x"}\n{"schema": ["s"], "encoding": "avro", "data": {}}\n')

    with pytest.raises(ValueError, match=r'events\.jsonl:2: "schema" must name the avro schema'):
        read_recording(path)


@pytest.mark.parametrize(
    ("text", "expected"),
    [("a\nbcdef", "a\\nb…"), ("abc\n", "abc\\n"), ("abcde", "abcde"), ("abcdef", "abcd…")],
)
def test_preview_counts_the_escaped_characters(text, expected):
    assert preview(Event(text.encode()), width=5) == expected


@pytest.mark.parametrize(
    ("line", "error"),
    [
        ('{"data": "x", "encoding": ["json"]}', '"encoding" must be a string'),
        ('{"data": ' + "[" * 100_000 + "]" * 100_000 + "}", "the data is nested too deeply"),
    ],
)
def test_odd_lines_are_errors_that_name_the_line(tmp_path, line, error):
    path = tmp_path / "events.jsonl"
    path.write_text(line)

    with pytest.raises(ValueError, match=f"events.jsonl:1: {error}"):
        read_recording(path)


HIDDEN = '{"email": "SECRET"}'
MASKED = '{"email":"***REDACTED***"}'


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("\ufeff" + HIDDEN, "\ufeff" + MASKED),
        (f'{HIDDEN}\n{HIDDEN}\n{{"n": 1.10}}\n', f'{MASKED}\n{MASKED}\n{{"n":1.10}}\n'),
        (HIDDEN + HIDDEN, MASKED + MASKED),
        ("\u00a0" + HIDDEN + "\0", "\u00a0" + MASKED + "\0"),
        ("[" * 100_000 + HIDDEN + "]" * 100_000, "***REDACTED***"),
        ("login failed: " + HIDDEN, "***REDACTED***"),
        (json.dumps("login failed: " + HIDDEN), json.dumps("***REDACTED***")),
        ('{"email": "SECRET", "cut o', "***REDACTED***"),
        ('he said "email": SECRET', "***REDACTED***"),
        ("the email is a secret", "the email is a secret"),
        (r'INFO {"e\u006dail": "SECRET"}', "***REDACTED***"),
        (r'x "{\"email\"\n:\"SECRET\"}"', "***REDACTED***"),
        ('{"n": 1.10}\n[2]', '{"n": 1.10}\n[2]'),
        ('{"n": 1, "cut o', '{"n": 1, "cut o'),
    ],
)
def test_redact_text_that_is_not_just_one_json_value(text, expected):
    event = Event(json.dumps({"log": text}).encode(), {"log": text})

    redacted = redact_event(event, {"email"})

    assert redacted.attributes == {"log": expected}
    assert json.loads(redacted.data) == {"log": expected}


def test_redact_reads_a_payload_of_json_lines():
    unread = []

    redacted = redact_event(Event(f"{HIDDEN}\n{HIDDEN}\n".encode()), {"email"}, unread.append)

    assert redacted.data.decode() == f"{MASKED}\n{MASKED}\n"
    assert unread == []
