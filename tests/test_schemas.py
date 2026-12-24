import base64
import io
import json

import fastavro
import pytest
from google.api_core.exceptions import PermissionDenied

from pubsub_replay import schemas
from pubsub_replay.pubsub import SchemaLookup, with_schemas
from pubsub_replay.recording import Event, read_recording, redact_event, write_recording
from pubsub_replay.redaction import Keys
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
    redacted = PROTO.codec.decode(
        redact_event(Event(PROTO.codec.encode(LOGIN), schema=PROTO), {"email", "emails", "count"}).data
    )

    assert redacted == {
        **{k: v for k, v in LOGIN.items() if k != "count"},
        "profile": {"email": REDACTED, "age": 30},
        "others": [{"email": REDACTED}, {"age": 5}],
        "labels": {"email": REDACTED, "plan": "pro"},
        "emails": [REDACTED],
        "by_name": {"x": {"email": REDACTED}},
    }


def test_redact_accepts_the_json_name_of_a_protobuf_field():
    data = redact_event(Event(PROTO.codec.encode({"user_id": "u1"}), schema=PROTO), {"userId"}).data

    assert PROTO.codec.decode(data) == {"user_id": REDACTED}


def test_redact_reaches_every_place_in_an_avro_record():
    data = redact_event(Event(avro_payload(), schema=AVRO), {"email", "age", "token", "at", "kind"}).data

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
    assert UNION.codec.decode(redact_event(Event(data, schema=UNION), {"id"}).data)["event"] == expected


def test_redact_an_avro_uuid():
    field = {"name": "id", "type": {"type": "string", "logicalType": "uuid"}}
    schema = Schema("s", "avro", json.dumps({"type": "record", "name": "A", "fields": [field]}))
    data = schema.codec.encode({"id": "12345678-1234-5678-1234-567812345678"})

    redacted = redact_event(Event(data, schema=schema), {"id"})

    assert redacted.schema == schema
    assert schema.codec.decode(redacted.data) == {"id": "00000000-0000-0000-0000-000000000000"}


def test_a_required_protobuf_field_is_set_to_its_default():
    schema = Schema("s", "protobuf", 'syntax = "proto2"; message A { required int64 ssn = 1; }')
    data = schema.codec.encode({"ssn": 123456789})

    redacted = redact_event(Event(data, schema=schema), {"ssn"})

    assert schema.codec.decode(redacted.data) == {"ssn": "0"}


def test_a_required_protobuf_message_is_set_to_the_least_it_takes():
    definition = """
    syntax = "proto2";
    message A {
      required B b = 1;
      message B { required int64 ssn = 1; required string s = 2; optional int32 n = 3; }
    }
    """
    schema = Schema("s", "protobuf", definition)
    data = schema.codec.encode({"b": {"ssn": 123456789, "s": "x", "n": 1}})

    redacted = redact_event(Event(data, schema=schema), {"b"})

    assert schema.codec.decode(redacted.data) == {"b": {"ssn": "0", "s": REDACTED}}


def test_a_payload_that_cannot_be_masked_is_replaced_as_a_whole(monkeypatch):
    def fail(self, value, keys):
        raise ValueError("no way")

    monkeypatch.setattr(schemas.ProtobufCodec, "fit", fail)

    assert redact_event(Event(PROTO.codec.encode(LOGIN), schema=PROTO), {"email"}) == Event(REDACTED.encode())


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

    redacted = redact_event(event, {"email"})

    assert schema.codec.decode(redacted.data) == {"detail": {**detail, "value": {"email": REDACTED}}}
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


def record(**fields):
    return {"type": "record", "name": "R", "fields": [{"name": k, "type": t} for k, t in fields.items()]}


HIDDEN = '{"email": "SECRET"}'


def in_base64(text):
    return base64.b64encode(text.encode()).decode()


PACKED = in_base64(HIDDEN)
MASKED = in_base64(f'{{"email":"{REDACTED}"}}')
ANY = """import "google/protobuf/any.proto";
    message M { message I { string note = 1; } google.protobuf.Any p = 1; }"""
ANY_TYPE = "type.googleapis.com/google.protobuf.Any"
USER = {"type": "record", "name": "V", "fields": [{"name": "email", "type": "string"}]}


@pytest.mark.parametrize(
    ("type", "definition", "message", "expected"),
    [
        (  # a small long comes back from Avro as an int
            "avro",
            record(email=["int", "long"], n="string"),
            {"email": {"long": 777}, "n": "a"},
            {"email": {"int": 0}, "n": "a"},
        ),
        (  # the type that is masked is not the one the marker has
            "avro",
            record(email=["null", "string", "int"]),
            {"email": {"int": 777}},
            {"email": {"string": REDACTED}},
        ),
        ("avro", record(blob="bytes"), {"blob": HIDDEN}, {"blob": f'{{"email":"{REDACTED}"}}'}),
        (  # the record could be taken for the map
            "avro",
            record(u=[{"type": "map", "values": "string"}, {**record(user=USER), "name": "U"}]),
            {"u": {"U": {"user": {"email": "SECRET"}}}},
            {"u": {"U": {"user": {"email": REDACTED}}}},
        ),
        (  # another name in JSON
            "protobuf",
            'message M { message U { string email = 1; int32 age = 2; } U u = 1 [json_name = "customer"]; }',
            {"customer": {"email": "SECRET", "age": 3}},
            {"customer": {"email": REDACTED, "age": 3}},
        ),
        (
            "protobuf",
            'message M { string email = 1 [json_name = "mail"]; string n = 2; }',
            {"mail": "SECRET", "n": "a"},
            {"mail": REDACTED, "n": "a"},
        ),
        (  # names that differ only in how they are spelled
            "protobuf",
            "message M { message U { string email = 1; } U user_info = 1; string userinfo = 2; }",
            {"userInfo": {"email": "SECRET"}, "userinfo": "b"},
            {"userInfo": {"email": REDACTED}, "userinfo": "b"},
        ),
        (
            "protobuf",
            ANY,
            {"p": {"@type": "type.googleapis.com/M.I", "note": HIDDEN}},
            {"p": {"@type": "type.googleapis.com/M.I", "note": f'{{"email":"{REDACTED}"}}'}},
        ),
        (  # bytes are not text, whatever the encoding of JSON makes them look like
            "avro",
            record(blob="bytes"),
            {"blob": '{"email":"SECRET","city":"Łódź"}'.encode().decode("latin-1")},
            {"blob": '{"email":"***REDACTED***","city":"\\u0141\\u00f3d\\u017a"}'},
        ),
        (
            "avro",
            record(blob=["null", "bytes"]),
            {"blob": {"bytes": '{"é-mail":"SECRET","email":"SECRET"}'.encode().decode("latin-1")}},
            {"blob": {"bytes": '{"\\u00e9-mail":"***REDACTED***","email":"***REDACTED***"}'}},
        ),
        (
            "protobuf",
            "message M { bytes blob = 1; repeated bytes l = 2; map<string, bytes> m = 3; bytes other = 4; }",
            {
                "blob": in_base64(HIDDEN),
                "l": [in_base64(HIDDEN)],
                "m": {"k": in_base64(HIDDEN)},
                "other": "AP8=",
            },
            {"blob": MASKED, "l": [MASKED], "m": {"k": MASKED}, "other": "AP8="},
        ),
        (  # an empty Any
            "protobuf",
            'import "google/protobuf/any.proto";'
            ' message M { google.protobuf.Any p = 1; string email = 2 [json_name = "mail"]; }',
            {"p": {}, "mail": "SECRET"},
            {"p": {}, "mail": REDACTED},
        ),
        (
            "protobuf",
            'import "google/protobuf/any.proto"; import "google/protobuf/wrappers.proto";'
            " message M { google.protobuf.Any p = 1; google.protobuf.BytesValue unused = 2; }",
            {"p": {"@type": "type.googleapis.com/google.protobuf.BytesValue", "value": PACKED}},
            {"p": {"@type": "type.googleapis.com/google.protobuf.BytesValue", "value": MASKED}},
        ),
        (
            "protobuf",
            'import "google/protobuf/any.proto";'
            " message M { google.protobuf.Any p = 1; message I { int32 email = 1; int32 n = 2; } }",
            {"p": {"@type": ANY_TYPE, "value": {"@type": "type.googleapis.com/M.I", "email": 7, "n": 1}}},
            {"p": {"@type": ANY_TYPE, "value": {"@type": "type.googleapis.com/M.I", "n": 1}}},
        ),
        (  # extensions
            "proto2",
            "package p; message M { optional int32 n = 1; extensions 100 to 200; extend M {"
            " optional string email = 100; optional bytes raw = 101; optional X x = 102; }"
            " message X { optional int32 email = 1; optional int32 n = 2; } }",
            {"n": 1, "[p.M.email]": "SECRET", "[p.M.raw]": PACKED, "[p.M.x]": {"email": 7, "n": 2}},
            {"n": 1, "[p.M.email]": REDACTED, "[p.M.raw]": MASKED, "[p.M.x]": {"n": 2}},
        ),
        (  # another name for older readers
            "avro",
            {
                "type": "record",
                "name": "R",
                "fields": [{"name": "m", "aliases": ["email"], "type": "string"}],
            },
            {"m": "SECRET"},
            {"m": REDACTED},
        ),
        (  # a blank record would hold a blank record and so on
            "avro",
            record(email=["R", "int"]),
            {"email": {"int": 777}},
            {"email": {"int": 0}},
        ),
        (  # a message that looks like a list, as it has something called add
            "protobuf",
            "message M { message O { int32 add = 1; } O op = 1; int32 email = 2; }",
            {"op": {"add": 3}, "email": 777},
            {"op": {"add": 3}},
        ),
    ],
)
def test_nothing_to_mask_gets_past_a_schema(type, definition, message, expected):
    if type == "avro":
        schema = Schema("s", type, json.dumps(definition))
    else:
        syntax = "proto3" if type == "protobuf" else type
        schema = Schema("s", "protobuf", f'syntax = "{syntax}"; {definition}')
    packed = schema.codec.encode(message)

    assert redacted_json(message, {"email", "é-mail"}, schema) == expected
    binary = redact_event(Event(packed, schema=schema), {"email", "é-mail"})
    assert binary == Event(schema.codec.encode(expected), schema=schema)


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


def test_a_schema_may_come_after_its_messages(tmp_path):
    path = tmp_path / "events.jsonl"
    schema = {"schema": "s", "type": PROTO.type, "definition": PROTO.definition}
    first = {"message_id": "1", "encoding": "protobuf", "schema": "s", "data": {"user_id": "u1"}}
    path.write_text("\n".join(json.dumps(line) for line in (first, {"message_id": "2", "data": "x"}, schema)))

    events = read_recording(path)

    assert [event.message_id for event in events] == ["1", "2"]
    assert events[0].data == PROTO.codec.encode({"user_id": "u1"})


def test_json_that_does_not_fit_is_reported_and_masked_by_both_names_of_a_field():
    definition = 'syntax = "proto3"; message A { string user_email = 1 [json_name = "mail"]; }'
    schema = Schema("s", "protobuf", definition)
    unread = []
    event = json_encoded({"unknown": 1, "mail": "SECRET"}, schema)

    redacted = redact_event(event, {"user_email"}, unread.append, lambda event: schema)

    assert json.loads(redacted.data) == {"unknown": 1, "mail": REDACTED}
    assert unread == [event]


def test_a_key_that_was_found_by_its_other_name_is_not_missing():
    schema = Schema(
        "s", "protobuf", 'syntax = "proto3"; message A { string email = 1 [json_name = "mail"]; }'
    )
    keys = Keys(["email", "phone"])

    redact_event(json_encoded({"mail": "SECRET"}, schema), keys, json_schema=lambda event: schema)

    assert keys.missing(["email", "phone"]) == ["phone"]


def test_an_avro_schema_that_refers_to_itself_is_kept_as_base64():
    kids = {"name": "kids", "type": {"type": "array", "items": "Node"}}
    schema = Schema("s", "avro", json.dumps({"type": "record", "name": "Node", "fields": [kids]}))
    warnings = []
    event = Event(b"\x02\x00\x00", {"googclient_schemaencoding": "BINARY", "googclient_schemaname": "s"})

    [result] = with_schemas([event], SchemaLookup(lambda name: schema), warn=warnings.append)

    assert result == event
    assert "is kept as base64: the payload has no JSON form" in warnings[0]


@pytest.mark.parametrize(
    "text", ['INFO {"email": "SECRET"}', '{"email": "SECRET"', '\x00{"email": "SECRET"}\x01']
)
def test_bytes_that_are_not_quite_json_are_masked_as_a_whole(text):
    proto = Schema("p", "protobuf", 'syntax = "proto3"; message M { bytes raw = 1; int32 n = 2; }')
    avro = Schema("a", "avro", json.dumps(record(raw="bytes", n="int")))

    assert redacted_json({"raw": in_base64(text), "n": 1}, {"email"}, proto) == {
        "raw": in_base64(REDACTED),
        "n": 1,
    }
    assert redacted_json({"raw": text, "n": 1}, {"email"}, avro) == {"raw": "", "n": 1}


def test_a_default_that_looks_like_a_record_is_no_schema():
    inner = {
        "type": "record",
        "name": "C",
        "fields": [{"name": "fields", "type": {"type": "array", "items": "string"}}],
    }
    definition = record(email="string", c=inner)
    definition["fields"][1]["default"] = {"fields": ["id"]}
    schema = Schema("s", "avro", json.dumps(definition))

    assert redacted_json({"email": "SECRET", "c": {"fields": ["q"]}}, {"email"}, schema) == {
        "email": REDACTED,
        "c": {"fields": ["q"]},
    }
