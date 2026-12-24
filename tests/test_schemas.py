import io
import json

import fastavro
import pytest
from google.api_core.exceptions import PermissionDenied

from pubsub_replay import schemas
from pubsub_replay.pubsub import SchemaLookup, with_schemas
from pubsub_replay.recording import Event, read_recording, redact_event, write_recording
from pubsub_replay.schemas import REDACTED, Schema

PROTO = Schema(
    "projects/p/schemas/login@1",
    "protobuf",
    """
    syntax = "proto3";
    package events.v1;
    import "google/protobuf/timestamp.proto";
    message Login {
      string user_id = 1;
      Profile profile = 2;
      repeated Profile others = 3;
      int64 count = 4;
      Kind kind = 5;
      bytes token = 6;
      map<string, string> labels = 7;
      google.protobuf.Timestamp at = 8;
      repeated string emails = 9;
      map<string, Profile> by_name = 10;
      message Profile { string email = 1; int32 age = 2; }
      enum Kind { NONE = 0; SSO = 1; }
    }
    """,
)
LOGIN = {
    "user_id": "u1",
    "profile": {"email": "a@b.pl", "age": 30},
    "others": [{"email": "c@d.pl"}, {"age": 5}],
    "count": "9007199254740993",
    "kind": "SSO",
    "token": "AP8=",
    "labels": {"email": "e@f.pl", "plan": "pro"},
    "at": "2026-12-24T10:00:00Z",
    "emails": ["g@h.pl", "i@j.pl"],
    "by_name": {"x": {"email": "k@l.pl"}},
}

AVRO_DEFINITION = {
    "type": "record",
    "name": "Login",
    "fields": [
        {"name": "user_id", "type": "string"},
        {"name": "email", "type": ["null", "string"], "default": None},
        {"name": "at", "type": {"type": "long", "logicalType": "timestamp-millis"}},
        {"name": "token", "type": "bytes"},
        {"name": "kind", "type": {"type": "enum", "name": "Kind", "symbols": ["NONE", "SSO"]}},
        {
            "name": "others",
            "type": {
                "type": "array",
                "items": {
                    "type": "record",
                    "name": "Profile",
                    "fields": [{"name": "email", "type": "string"}, {"name": "age", "type": ["null", "int"]}],
                },
            },
        },
        {"name": "profile", "type": ["null", "Profile"]},
        {"name": "labels", "type": {"type": "map", "values": "string"}},
    ],
}
AVRO = Schema("projects/p/schemas/login@2", "avro", json.dumps(AVRO_DEFINITION))


def avro_payload():
    stream = io.BytesIO()
    value = {
        "user_id": "u1",
        "email": "a@b.pl",
        "at": 1_700_000_000_123,
        "token": b"\x00\xff",
        "kind": "SSO",
        "others": [{"email": "c@d.pl", "age": 7}],
        "profile": {"email": "e@f.pl", "age": None},
        "labels": {"email": "g@h.pl", "plan": "pro"},
    }
    fastavro.schemaless_writer(stream, fastavro.parse_schema(AVRO_DEFINITION), value)
    return stream.getvalue()


def test_protobuf_is_recorded_as_json_and_replayed_as_the_same_bytes(tmp_path):
    path = tmp_path / "events.jsonl"
    data = PROTO.codec.encode(LOGIN)

    write_recording(path, [Event(data, schema=PROTO), Event(data, schema=PROTO)])

    lines = [json.loads(line) for line in path.read_text().splitlines()]
    assert [line.get("encoding") for line in lines] == [None, "protobuf", "protobuf"]
    assert lines[0] == {"schema": PROTO.name, "type": "protobuf", "definition": PROTO.definition}
    assert lines[1]["data"] == LOGIN
    assert read_recording(path) == [Event(data, schema=PROTO)] * 2


def test_avro_is_recorded_as_json_and_replayed_as_the_same_bytes(tmp_path):
    path = tmp_path / "events.jsonl"

    write_recording(path, [Event(avro_payload(), schema=AVRO)])

    data = json.loads(path.read_text().splitlines()[1])["data"]
    assert (data["user_id"], data["email"], data["kind"]) == ("u1", {"string": "a@b.pl"}, "SSO")
    assert read_recording(path) == [Event(avro_payload(), schema=AVRO)]


def test_raw_ignores_the_schema(tmp_path):
    path = tmp_path / "events.jsonl"

    write_recording(path, [Event(b"\x0a\x02u1", schema=PROTO)], raw=True)

    [record] = [json.loads(line) for line in path.read_text().splitlines()]
    assert (record["encoding"], record["data"]) == ("base64", "CgJ1MQ==")
    assert "schema" not in record


def test_redact_reaches_every_place_in_a_protobuf_message():
    redacted = PROTO.codec.decode(PROTO.codec.redact(PROTO.codec.encode(LOGIN), {"email", "emails", "count"}))

    assert redacted == {
        **{k: v for k, v in LOGIN.items() if k != "count"},
        "profile": {"email": REDACTED, "age": 30},
        "others": [{"email": REDACTED}, {"age": 5}],
        "labels": {"email": REDACTED, "plan": "pro"},
        "emails": [REDACTED, REDACTED],
        "by_name": {"x": {"email": REDACTED}},
    }


def test_redact_accepts_the_json_name_of_a_protobuf_field():
    data = PROTO.codec.redact(PROTO.codec.encode({"user_id": "u1"}), {"userId"})

    assert PROTO.codec.decode(data) == {"user_id": REDACTED}


def test_redact_reaches_every_place_in_an_avro_record():
    data = AVRO.codec.redact(avro_payload(), {"email", "age", "token", "at", "kind"})

    assert b"@" not in data
    redacted = AVRO.codec.decode(data)
    assert redacted["user_id"] == "u1"
    assert redacted["email"] == {"string": REDACTED}
    assert (redacted["at"], redacted["token"], redacted["kind"]) == (0, "", "NONE")
    assert redacted["others"] == [{"email": REDACTED, "age": None}]
    assert redacted["labels"] == {"email": REDACTED, "plan": "pro"}


@pytest.mark.parametrize(
    ("schema", "error"),
    [
        (Schema("s", "protobuf", 'syntax = "proto3"; message A { strin a = 1; }'), "cannot compile"),
        (Schema("s", "protobuf", 'syntax = "proto3"; message A {} message B {}'), "one top-level message"),
        (Schema("s", "avro", "{"), "cannot read the Avro schema"),
        (Schema("s", "avro", '{"type": "nonsense"}'), "cannot read the Avro schema"),
        (Schema("s", "thrift", ""), "unknown schema type"),
    ],
)
def test_a_schema_that_cannot_be_used_is_reported(schema, error):
    with pytest.raises(ValueError, match=error):
        _ = schema.codec


def test_a_missing_extra_is_reported(monkeypatch):
    def codec(definition):
        raise ImportError("No module named fastavro", name="fastavro")

    monkeypatch.setitem(schemas.CODECS, "avro", codec)

    with pytest.raises(
        ValueError, match="fastavro is missing: install pubsub-replay with the 'schemas' extra"
    ):
        _ = Schema("s", "avro", "{}").codec


@pytest.mark.parametrize(
    ("line", "error"),
    [
        ('{"encoding": "protobuf", "data": {}}', '"schema" must name the protobuf schema'),
        ('{"encoding": "protobuf", "schema": "other", "data": {}}', '"schema" must name the protobuf schema'),
        ('{"encoding": "avro", "schema": "login", "data": {}}', '"schema" must name the avro schema'),
        ('{"encoding": "protobuf", "schema": "login", "data": {"nope": 1}}', "does not fit the schema"),
        ('{"encoding": "protobuf", "schema": "login", "data": {"id": {}}}', "does not fit the schema"),
        ('{"encoding": "protobuf", "schema": "login", "data": "x"}', "must be a JSON object"),
        ('{"schema": "x", "definition": "y"}', "a schema line needs exactly these strings"),
    ],
)
def test_mistakes_with_schemas_name_the_line(tmp_path, line, error):
    path = tmp_path / "events.jsonl"
    schema = {
        "schema": "login",
        "type": "protobuf",
        "definition": 'syntax = "proto3"; message Login { string id = 1; }',
    }
    path.write_text(json.dumps(schema) + "\n" + line + "\n")

    with pytest.raises(ValueError, match=f"events.jsonl:2: .*{error}"):
        read_recording(path)


def test_avro_data_of_the_wrong_shape_is_reported():
    with pytest.raises(ValueError, match="does not fit the schema"):
        AVRO.codec.encode({"user_id": 5})


def binary(data, name="projects/p/schemas/login", message_id="1"):
    attributes = {
        "googclient_schemaname": name,
        "googclient_schemarevisionid": "1",
        "googclient_schemaencoding": "BINARY",
    }
    return Event(data, attributes, message_id=message_id)


def test_with_schemas_fetches_each_schema_once_and_only_for_binary_messages():
    fetched = []

    def fetch(name):
        fetched.append(name)
        return PROTO

    json_encoded = Event(b"{}", {"googclient_schemaencoding": "JSON", "googclient_schemaname": "s"})
    events = [Event(b"plain"), json_encoded, binary(b"\x0a\x02u1"), binary(b"")]

    result = list(with_schemas(events, SchemaLookup(fetch)))

    assert [event.schema for event in result] == [None, None, PROTO, PROTO]
    assert [event.data for event in result] == [event.data for event in events]
    assert fetched == ["projects/p/schemas/login@1"]


def test_with_schemas_keeps_a_message_the_schema_does_not_fully_describe():
    warnings = []
    unknown_field = b"\x0a\x02u1" + b"\xfa\x06\x01x"  # field 111

    result = list(
        with_schemas(
            [binary(unknown_field), binary(b"\xff", message_id="2")],
            SchemaLookup(lambda name: PROTO),
            warn=warnings.append,
        )
    )

    assert [(event.data, event.schema) for event in result] == [(unknown_field, None), (b"\xff", None)]
    assert "message 1 is kept as base64: it would not come back the same from JSON" in warnings[0]
    assert "message 2 is kept as base64: the payload does not fit the schema" in warnings[1]


def test_with_schemas_goes_on_without_access_to_the_schema():
    warnings = []

    def fetch(name):
        raise PermissionDenied("pubsub.schemas.get")

    result = list(with_schemas([binary(b"a"), binary(b"b")], SchemaLookup(fetch, warnings.append)))

    assert [event.schema for event in result] == [None, None]
    [warning] = warnings
    assert "login@1 are kept as base64: 403 pubsub.schemas.get" in warning


UNION = Schema(
    "events",
    "avro",
    json.dumps(
        {
            "type": "record",
            "name": "Envelope",
            "namespace": "a.b",
            "fields": [
                {
                    "name": "event",
                    "type": [
                        {"type": "record", "name": "Created", "fields": [{"name": "id", "type": "string"}]},
                        {"type": "record", "name": "Deleted", "fields": [{"name": "id", "type": "string"}]},
                        {
                            "type": "record",
                            "name": "Merged",
                            "fields": [{"name": "id", "type": "long"}, {"name": "n", "type": "int"}],
                        },
                        {"type": "map", "values": "string"},
                    ],
                },
                {"name": "size", "type": ["null", "int", "long"]},
            ],
        }
    ),
)


@pytest.mark.parametrize(
    ("data", "value"),
    [
        (b"\x00\x027\x00", {"event": {"a.b.Created": {"id": "7"}}, "size": None}),
        (b"\x02\x027\x02\x0a", {"event": {"a.b.Deleted": {"id": "7"}}, "size": {"int": 5}}),
        (b"\x04\x0e\x02\x00", {"event": {"a.b.Merged": {"id": 7, "n": 1}}, "size": None}),
        (b"\x06\x02\x04id\x027\x00\x00", {"event": {"map": {"id": "7"}}, "size": None}),
    ],
)
def test_avro_keeps_the_type_chosen_in_a_union(data, value):
    assert UNION.codec.decode(data) == value
    assert UNION.codec.encode(value) == data
    assert UNION.codec.survives(data)


def test_avro_that_json_cannot_tell_apart_does_not_survive():
    small_number_as_long = b"\x00\x027\x04\x0a"

    assert not UNION.codec.survives(small_number_as_long)


@pytest.mark.parametrize(
    ("data", "expected"),
    [
        (b"\x02\x027\x00", {"a.b.Deleted": {"id": REDACTED}}),
        (b"\x04\x0e\x02\x00", {"a.b.Merged": {"id": 0, "n": 1}}),
        (b"\x06\x02\x04id\x027\x00\x00", {"map": {"id": REDACTED}}),
    ],
)
def test_redact_in_a_union_of_records(data, expected):
    assert UNION.codec.decode(UNION.codec.redact(data, {"id"}))["event"] == expected


def test_redact_an_avro_uuid():
    field = {"name": "id", "type": {"type": "string", "logicalType": "uuid"}}
    schema = Schema("s", "avro", json.dumps({"type": "record", "name": "A", "fields": [field]}))
    data = schema.codec.encode({"id": "12345678-1234-5678-1234-567812345678"})

    redacted = redact_event(Event(data, schema=schema), {"id"})

    assert redacted.schema == schema
    assert schema.codec.decode(redacted.data) == {"id": "00000000-0000-0000-0000-000000000000"}


def test_a_payload_that_cannot_be_masked_is_replaced_as_a_whole():
    schema = Schema("s", "protobuf", 'syntax = "proto2"; message A { required int64 ssn = 1; }')
    data = schema.codec.encode({"ssn": 123456789})

    assert redact_event(Event(data, schema=schema), {"ssn"}) == Event(REDACTED.encode())


def test_avro_nan_becomes_standard_json():
    field = {"name": "x", "type": "double"}
    schema = Schema("s", "avro", json.dumps({"type": "record", "name": "A", "fields": [field]}))
    data = b"\x00\x00\x00\x00\x00\x00\xf8\x7f"

    assert schema.codec.decode(data) == {"x": "NaN"}
    assert schema.codec.survives(data)


def test_redact_reaches_into_json_inside_a_string_field():
    proto = Schema(
        "p",
        "protobuf",
        'syntax = "proto3"; message A { string body = 1; repeated string l = 2; map<string, string> m = 3; }',
    )
    avro = Schema(
        "a", "avro", '{"type": "record", "name": "A", "fields": [{"name": "body", "type": "string"}]}'
    )
    inner = '{"email":"a@b.pl"}'

    for schema, value in ((proto, {"body": inner, "l": [inner], "m": {"k": inner}}), (avro, {"body": inner})):
        redacted = redact_event(Event(schema.codec.encode(value), schema=schema), {"email"})

        assert redacted.schema == schema
        assert b"a@b.pl" not in redacted.data
        assert json.loads(schema.codec.decode(redacted.data)["body"]) == {"email": REDACTED}


def test_redact_does_not_miss_what_is_packed_in_an_any():
    definition = """
    syntax = "proto3";
    import "google/protobuf/any.proto";
    import "google/protobuf/struct.proto";
    message A { google.protobuf.Any detail = 1; google.protobuf.Struct unused = 2; }
    """
    schema = Schema("s", "protobuf", definition)
    detail = {"@type": "type.googleapis.com/google.protobuf.Struct", "value": {"email": "a@b.pl"}}
    event = Event(schema.codec.encode({"detail": detail}), schema=schema)

    assert redact_event(event, {"email"}) == Event(REDACTED.encode())
    assert redact_event(event, {"phone"}) == event


def test_any_can_hold_a_message_that_the_schema_defines():
    definition = """
    syntax = "proto3";
    package p;
    import "google/protobuf/any.proto";
    message A { google.protobuf.Any detail = 1; message B { string email = 1; int32 n = 2; } }
    """
    schema = Schema("s", "protobuf", definition)
    message = {"detail": {"@type": "type.googleapis.com/p.A.B", "email": "a@b.pl", "n": 1}}

    assert schema.codec.decode(schema.codec.encode(message)) == message


def json_encoded(value, schema=PROTO):
    attributes = {"googclient_schemaencoding": "JSON", "googclient_schemaname": schema.name}
    return Event(json.dumps(value).encode(), attributes)


def redacted_json(value, keys, schema):
    event = redact_event(json_encoded(value, schema), keys, json_schema=lambda event: schema)
    assert event.schema is None  # it is JSON already, so it is recorded as such
    schema.codec.encode(json.loads(event.data))  # raises if the topic would not accept it
    return json.loads(event.data)


def test_redacted_json_still_fits_a_protobuf_schema_and_keeps_its_spelling():
    message = {
        "userId": "u1",
        "count": 5,
        "kind": 1,
        "profile": {"email": "a@b.pl", "age": 30},
        "others": [{"email": "c@d.pl"}, {"age": 5}],
        "labels": {"count": "x", "plan": "pro"},
        "token": "",
    }

    assert redacted_json(message, {"age", "email", "token"}, PROTO) == {
        "userId": "u1",
        "count": 5,
        "kind": 1,
        "profile": {"email": REDACTED},
        "others": [{"email": REDACTED}, {}],
        "labels": {"count": "x", "plan": "pro"},
    }
    assert redacted_json(message, {"count", "user_id"}, PROTO) == {
        **{key: value for key, value in message.items() if key != "count"},
        "userId": REDACTED,
        "labels": {"count": REDACTED, "plan": "pro"},
    }


def test_redacted_json_still_fits_an_avro_schema():
    definition = {
        "type": "record",
        "name": "M",
        "fields": [
            {"name": "email", "type": ["null", "string"]},
            {"name": "age", "type": "long"},
            {"name": "note", "type": "string"},
        ],
    }
    schema = Schema("s", "avro", json.dumps(definition))
    message = {"email": {"string": "a@b.pl"}, "age": 30, "note": "hi"}

    assert redacted_json(message, {"email", "age"}, schema) == {
        "email": {"string": REDACTED},
        "age": 0,
        "note": "hi",
    }


def test_json_that_does_not_fit_its_schema_is_masked_all_the_same():
    event = json_encoded({"unknown": 1, "count": 5})

    redacted = redact_event(event, {"count"}, json_schema=lambda event: PROTO)

    assert json.loads(redacted.data) == {"unknown": 1, "count": REDACTED}


def test_the_schema_of_json_is_not_fetched_when_nothing_is_masked():
    asked = []

    redact_event(json_encoded({"count": 5}), {"email"}, json_schema=asked.append)

    assert asked == []


def test_json_is_masked_with_a_warning_when_its_schema_cannot_be_read():
    def fetch(name):
        raise PermissionDenied("no pubsub.schemas.get")

    warnings = []
    lookup = SchemaLookup(fetch, warnings.append)

    events = [
        redact_event(json_encoded({"count": n}), {"count"}, json_schema=lookup.for_json) for n in (1, 2)
    ]

    assert [json.loads(event.data) for event in events] == [{"count": REDACTED}] * 2
    [warning] = warnings
    assert "the topic may not accept them back" in warning
