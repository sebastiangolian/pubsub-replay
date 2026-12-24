import json

import pytest

from pubsub_replay.edit import has_value, matching_indexes, parse_assignment, parse_condition, set_value
from pubsub_replay.recording import Event
from pubsub_replay.schemas import Schema

EVENT = Event(b'{"user": {"id": 1}, "items": [{"n": 1}, {"n": 2}]}', {"event": "created"}, "k", "7")


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("data.user.id=7", ("data.user.id", 7)),
        ('data.user.id="7"', ("data.user.id", "7")),
        ("data.name=Ann = Bob", ("data.name", "Ann = Bob")),
        ('data={"a": null}', ("data", {"a": None})),
        ("data.x=Infinity", ("data.x", "Infinity")),
        ("data.x=1e999", ("data.x", "1e999")),
        # everything outside the payload is text, whatever it looks like
        ("attributes.a.b=", ("attributes.a.b", "")),
        ("attributes.version=1.10", ("attributes.version", "1.10")),
        ('attributes.json={"a":1}', ("attributes.json", '{"a":1}')),
        ("ordering_key=1e3", ("ordering_key", "1e3")),
    ],
)
def test_parse_assignment(text, expected):
    assert parse_assignment(text) == expected


@pytest.mark.parametrize(
    "text", ["data.x", "=1", "user.id=1", "attributes=1", "data..x=1", "ordering_key.x=1"]
)
def test_parse_assignment_refuses_other_paths(text):
    with pytest.raises(ValueError, match="PATH=VALUE|cannot use the path"):
        parse_assignment(text)


@pytest.mark.parametrize(
    ("path", "value", "expected"),
    [
        ("data.user.id", 2, {"user": {"id": 2}, "items": [{"n": 1}, {"n": 2}]}),
        ("data.user.name", "Ann", {"user": {"id": 1, "name": "Ann"}, "items": [{"n": 1}, {"n": 2}]}),
        ("data.items.1.n", [3], {"user": {"id": 1}, "items": [{"n": 1}, {"n": [3]}]}),
        ("data", {"a": 1}, {"a": 1}),
    ],
)
def test_set_a_value_in_the_payload(path, value, expected):
    assert json.loads(set_value(EVENT, path, value).data) == expected
    assert json.loads(EVENT.data)["user"] == {"id": 1}


def test_set_everything_else():
    event = set_value(set_value(EVENT, "attributes.retry", 3), "attributes.event", "deleted")
    event = set_value(set_value(event, "ordering_key", ""), "data", "plain")

    assert event == Event(b"plain", {"event": "deleted", "retry": "3"}, "", "7")


@pytest.mark.parametrize("path", ["data.nobody.id", "data.items.5.n", "data.items.x", "data.user.id.x"])
def test_set_inside_something_that_is_not_there_fails(path):
    with pytest.raises(ValueError, match="there is no data"):
        set_value(EVENT, path, 1)


def test_set_inside_a_payload_that_is_not_json_fails():
    with pytest.raises(ValueError, match="the payload is text, not JSON"):
        set_value(Event(b"hello"), "data.x", 1)


def test_set_a_value_in_a_payload_with_a_schema():
    schema = Schema("s", "protobuf", 'syntax = "proto3"; message A { string id = 1; int32 n = 2; }')
    event = Event(schema.codec.encode({"id": "a", "n": 1}), schema=schema)

    changed = set_value(event, "data.n", 5)

    assert schema.codec.decode(changed.data) == {"id": "a", "n": 5}
    with pytest.raises(ValueError, match="does not fit the schema"):
        set_value(event, "data.n", "many")


def test_set_refuses_a_number_that_is_not_json():
    with pytest.raises(ValueError):
        set_value(EVENT, "data.user.id", float("inf"))


def test_none_empties_a_text_field():
    assert set_value(Event(b"x", message_id="1"), "message_id", None) == Event(b"x")


EVENTS = [
    Event(b'{"id": 1, "ok": true, "tags": ["a", {"b": null}]}', {"event": "created", "a.b": "x"}, "k", "10"),
    Event(b'{"id": "1", "ok": 1, "price": 5.0}', {"event": "deleted"}, "", "11"),
    Event(b"plain", {"event": "created"}),
    Event(b"\xff"),
]


@pytest.mark.parametrize(
    ("condition", "expected"),
    [
        ("attributes.event=created", [0, 2]),
        ("attributes.a.b=x", [0]),
        ("attributes.missing=", []),
        ("data.id=1", [0, 1]),
        ("data.ok=true", [0]),
        ("data.ok=1", [1]),
        ("data.price=5", [1]),
        ("data.tags.0=a", [0]),
        ("data.tags.1.b=null", [0]),
        ("data.tags.7=a", []),
        ('data.tags=["a", {"b": null}]', [0]),
        ("data=plain", [2]),
        ("ordering_key=k", [0]),
        ("ordering_key=", [1, 2, 3]),
        ("message_id=11", [1]),
    ],
)
def test_where_finds_messages_by_a_value(condition, expected):
    assert matching_indexes(EVENTS, where=[parse_condition(condition)]) == expected


def test_where_and_select_have_to_match_both():
    where = {"attributes.event": "created", "data.id": 1}

    assert matching_indexes(EVENTS, "0-2", where) == [0]
    assert matching_indexes(EVENTS, "1-2", where) == []


def test_where_reads_a_payload_with_a_schema():
    schema = Schema("s", "protobuf", 'syntax = "proto3"; message A { int64 id = 1; }')

    assert has_value(Event(schema.codec.encode({"id": 7}), schema=schema), "data.id", 7)


@pytest.mark.parametrize("text", ["1.10", "1e3", "007", "true", "null"])
def test_where_finds_text_that_looks_like_something_else(text):
    events = [Event(json.dumps({"version": text}).encode())]

    assert matching_indexes(events, where=[parse_condition(f"data.version={text}")]) == [0]


def test_two_conditions_on_one_place_have_to_match_both():
    events = [Event(b'{"a": 1}'), Event(b'{"a": 2}')]

    assert matching_indexes(events, where=[("data.a", "1"), ("data.a", "2")]) == []


def test_where_tells_true_from_1_at_any_depth():
    events = [Event(b'{"a": [true, {"b": 1.0}]}'), Event(b'{"a": [1, {"b": 1}]}')]

    assert matching_indexes(events, where=[parse_condition('data.a=[1, {"b": 1}]')]) == [1]
