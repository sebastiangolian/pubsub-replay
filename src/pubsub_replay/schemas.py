"""Payloads of topics with a Pub/Sub schema: from binary protobuf or Avro to editable JSON, and back.

The work is done by grpcio-tools (which holds the protobuf compiler) and fastavro, installed with the
``schemas`` extra and imported only when a message needs them.
"""

from __future__ import annotations

import base64
import io
import json
import subprocess
import sys
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from functools import cached_property
from pathlib import Path
from typing import Any, Protocol

from .redaction import REDACTED, Keys, redact_bytes, redact_json


class Codec(Protocol):
    def decode(self, data: bytes) -> Any: ...
    def encode(self, value: Any) -> bytes: ...
    @property
    def synonyms(self) -> list[tuple[str, str]]:
        """Pairs of quite different names that stand for the same field."""

    def fit(self, value: Any, keys: Keys) -> Any:
        """Replace every marker in masked JSON that the schema does not take with a value that it does.

        It also masks ``keys`` in JSON inside binary fields, which only the schema can tell from text.
        """

    def survives(self, data: bytes) -> bool:
        """Whether decoding and encoding ``data`` again keeps everything in it."""


@dataclass(frozen=True)
class Schema:
    name: str  # projects/<project>/schemas/<name>@<revision>, or anything unique in a hand-written file
    type: str  # "protobuf" or "avro"
    definition: str

    @cached_property
    def codec(self) -> Codec:
        """Raises ValueError when the definition cannot be used or the ``schemas`` extra is missing."""
        if self.type not in CODECS:
            raise ValueError(f"unknown schema type {self.type!r} (use {' or '.join(CODECS)})")
        try:
            return CODECS[self.type](self.definition)
        except ImportError as e:
            raise ValueError(
                f"{e.name} is missing: install pubsub-replay with the 'schemas' extra (see the README)"
            ) from None


def redact_schema_json(codec: Codec, data: bytes, keys: Keys) -> bytes:
    """Mask ``keys`` in the JSON form of a message so that the result still fits the schema.

    It starts from JSON masked without regard to the schema. So whatever the schema looks like, a value that
    has to go is not there anymore when the schema comes in.
    """
    keys = keys.with_synonyms(codec.synonyms)
    written = json.loads(data)
    opened = codec.fit(written, keys)  # nothing is masked yet, so this only looks into binary fields
    if opened != written:
        data = json.dumps(opened).encode()
    masked = redact_json(data, keys) or data
    value = json.loads(masked)
    fitting = codec.fit(value, keys)
    codec.encode(fitting)  # raises if it does not fit after all
    return masked if fitting == value else json.dumps(fitting).encode()


def redact_binary(codec: Codec, data: bytes, keys: Keys) -> bytes:
    """Like ``redact_schema_json``, for a binary payload."""
    return codec.encode(json.loads(redact_schema_json(codec, json.dumps(codec.decode(data)).encode(), keys)))


class ProtobufCodec:
    def __init__(self, definition: str):
        import grpc_tools  # noqa: F401  (only to fail early when it is not installed)
        from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

        files = descriptor_pb2.FileDescriptorSet.FromString(_compile_proto(definition))
        # JSON needs the pool to find the type packed in a google.protobuf.Any.
        self._pool = pool = descriptor_pool.DescriptorPool()
        for file in files.file:  # imports come first
            pool.Add(file)
        messages = files.file[-1].message_type
        if len(messages) != 1:
            raise ValueError(f"expected one top-level message in the schema, found {len(messages)}")
        package = files.file[-1].package
        name = f"{package}.{messages[0].name}" if package else messages[0].name
        self._message = message_factory.GetMessageClass(pool.FindMessageTypeByName(name))

    def decode(self, data: bytes) -> Any:
        from google.protobuf.json_format import MessageToDict

        try:
            return MessageToDict(
                self._parse(data), preserving_proto_field_name=True, descriptor_pool=self._pool
            )
        except TypeError as e:  # google.protobuf.Any holding a type that the schema does not define
            raise ValueError(f"the payload does not fit the schema: {e}") from None

    def encode(self, value: Any) -> bytes:
        from google.protobuf.json_format import ParseDict, ParseError
        from google.protobuf.message import EncodeError

        if not isinstance(value, dict):
            raise ValueError("a protobuf message must be a JSON object")
        try:
            message = ParseDict(value, self._message(), descriptor_pool=self._pool)
            return message.SerializeToString(deterministic=True)
        except (ParseError, EncodeError, AttributeError, TypeError) as e:
            raise ValueError(f"the data does not fit the schema: {e}") from None

    @cached_property
    def synonyms(self) -> list[tuple[str, str]]:
        """The fields with a ``json_name`` of their own."""
        pairs = set()
        messages, seen = [self._message.DESCRIPTOR.file.message_types_by_name.values()], set()
        while messages:
            for message in messages.pop():
                if message.full_name not in seen:
                    seen.add(message.full_name)
                    pairs |= {(field.name, field.json_name) for field in message.fields}
                    messages.append(message.nested_types)
        plain = Keys(())
        return sorted(pair for pair in pairs if not plain.same(*pair))

    def fit(self, value: Any, keys: Keys) -> Any:
        return self._fit(self._message.DESCRIPTOR, value, keys)

    def survives(self, data: bytes) -> bool:
        # Fields the schema does not know are kept by the parser but not by JSON.
        return self._parse(data).SerializeToString(deterministic=True) == self.encode(self.decode(data))

    def _parse(self, data: bytes) -> Any:
        from google.protobuf.message import DecodeError

        try:
            return self._message.FromString(data)
        except DecodeError as e:
            raise ValueError(f"the payload does not fit the schema: {e}") from None

    def _fit(self, message: Any, value: Any, keys: Keys) -> Any:
        """``message`` is the descriptor of the message that ``value`` holds as JSON."""
        if message.full_name == "google.protobuf.BytesValue":
            return _open_base64(value, keys)
        if message.full_name == "google.protobuf.Any" and isinstance(value, dict) and "@type" in value:
            message = self._pool.FindMessageTypeByName(value["@type"].rpartition("/")[2])
            if message.full_name.startswith("google.protobuf.") and "value" in value:
                return {**value, "value": self._fit(message, value["value"], keys)}
        if not isinstance(value, dict) or message.full_name.startswith("google.protobuf."):
            return value  # these have their own JSON forms, such as any object for a Struct
        fields = {name: field for field in message.fields for name in (field.name, field.json_name)}
        fitting = {}
        for name, item in value.items():
            field = fields.get(name)
            if name.startswith("["):
                field = self._pool.FindExtensionByName(name[1:-1])
            if field is None:  # e.g. the @type of an Any
                fitting[name] = item
            elif item == REDACTED:
                if field.type == field.TYPE_STRING:
                    fitting[name] = [REDACTED] if _is_repeated(field) else REDACTED
                elif _is_required(field):
                    fitting[name] = _blank(field)
                # else leave the field out: no marker fits a number
            elif field.type == field.TYPE_BYTES:
                fitting[name] = (
                    [_open_base64(one, keys) for one in item]
                    if isinstance(item, list)
                    else _open_base64(item, keys)
                )
            elif field.message_type is None:
                fitting[name] = item
            elif field.message_type.GetOptions().map_entry:
                fitting[name] = self._fit_map(field.message_type.fields_by_name["value"], item, keys)
            elif isinstance(item, list):
                fitting[name] = [self._fit(field.message_type, one, keys) for one in item]
            else:
                fitting[name] = self._fit(field.message_type, item, keys)
        return fitting

    def _fit_map(self, field: Any, entries: Any, keys: Keys) -> Any:
        if field.type == field.TYPE_STRING or not isinstance(entries, dict):
            return entries
        kept = {key: item for key, item in entries.items() if item != REDACTED}
        if field.type == field.TYPE_BYTES:
            return {key: _open_base64(item, keys) for key, item in kept.items()}
        if field.message_type is None:
            return kept
        return {key: self._fit(field.message_type, item, keys) for key, item in kept.items()}


def _blank(field: Any) -> Any:
    """The JSON of the least that a required field takes."""
    if field.message_type is not None:
        return {inner.name: _blank(inner) for inner in field.message_type.fields if _is_required(inner)}
    if field.type == field.TYPE_STRING:
        return REDACTED
    return "" if field.type == field.TYPE_BYTES else field.default_value


def _open_base64(text: Any, keys: Keys) -> Any:
    """Mask ``keys`` in a protobuf ``bytes`` field that holds JSON."""
    if not isinstance(text, str):
        return text
    # JSON may use either alphabet and leave out the padding.
    data = base64.urlsafe_b64decode(text.replace("+", "-").replace("/", "_") + "=" * (-len(text) % 4))
    masked = redact_bytes(data, keys)
    return text if masked == data else base64.b64encode(masked).decode()


def _is_repeated(field: Any) -> bool:
    # Newer versions of protobuf warn about ``label``, older ones have nothing else.
    return field.is_repeated if hasattr(field, "is_repeated") else field.label == field.LABEL_REPEATED


def _is_required(field: Any) -> bool:
    return field.is_required if hasattr(field, "is_required") else field.label == field.LABEL_REQUIRED


def _compile_proto(definition: str) -> bytes:
    """Run protoc in its own process, because it writes errors straight to the terminal."""
    with tempfile.TemporaryDirectory() as folder:
        source, output = Path(folder, "schema.proto"), Path(folder, "schema.bin")
        source.write_text(definition, encoding="utf-8")
        command = [sys.executable, "-m", "grpc_tools.protoc", f"-I{folder}", "--include_imports"]
        result = subprocess.run(
            [*command, f"--descriptor_set_out={output}", str(source)], capture_output=True, text=True
        )
        if result.returncode:
            raise ValueError(f"cannot compile the protobuf schema: {result.stderr.strip()}")
        return output.read_bytes()


class AvroCodec:
    """Uses Avro's own JSON encoding, where a value of a union names its type: ``{"string": "a"}``."""

    def __init__(self, definition: str):
        import fastavro

        self._fastavro = fastavro
        self._definition = definition
        self._named: dict[str, Any] = {}
        try:
            self._schema = fastavro.parse_schema(json.loads(definition), self._named)
        except (ValueError, KeyError, fastavro.schema.SchemaParseException) as e:
            raise ValueError(f"cannot read the Avro schema: {e}") from None

    def decode(self, data: bytes) -> Any:
        native = self._read(data)
        text = io.StringIO()
        try:
            self._fastavro.json_writer(text, self._schema, [native])
        except Exception as e:  # fastavro cannot write some schemas that refer to themselves
            raise ValueError(f"the payload has no JSON form: {type(e).__name__}: {e}") from None
        return json.loads(text.getvalue(), parse_constant=str)  # NaN is not JSON, "NaN" is

    def encode(self, value: Any) -> bytes:
        try:
            return self._write(self._from_json(self._schema, value))
        except Exception as e:  # fastavro lets all kinds of errors through for data of the wrong shape
            raise ValueError(f"the data does not fit the schema: {type(e).__name__}: {e}") from None

    @cached_property
    def synonyms(self) -> list[tuple[str, str]]:
        """The fields with aliases."""
        pairs: list[tuple[str, str]] = []

        def look(schema: Any) -> None:  # only where a type may stand, as a default value can look like one
            if isinstance(schema, list):
                for branch in schema:
                    look(branch)
            elif isinstance(schema, dict):
                for place in ("type", "items", "values"):
                    look(schema.get(place))
                if schema.get("type") in ("record", "error"):
                    for field in schema["fields"]:
                        pairs.extend((field["name"], alias) for alias in field.get("aliases", []))
                        look(field["type"])

        look(json.loads(self._definition))
        return pairs

    def fit(self, value: Any, keys: Keys) -> Any:
        return self._fit(self._schema, value, keys)

    def survives(self, data: bytes) -> bool:
        # The bytes have to match, because values alone do not tell which type of a union they are.
        return self.encode(self.decode(data)) == data

    def _from_json(self, schema: Any, value: Any) -> Any:
        """Read Avro's JSON encoding. fastavro can do it too, but forgets which record of a union it was."""
        if isinstance(schema, list):
            if value is None:
                return None
            if not isinstance(value, dict) or len(value) != 1:
                raise ValueError(f'a union needs a type and a value, like {{"string": "a"}}, got {value!r}')
            [(name, inner)] = value.items()
            for branch in self._branches(schema):
                kind = _kind(branch)
                if name == self._name(branch):
                    native = self._from_json(branch, inner)
                    # (name, value) tells fastavro which type to write; for others it goes by the value.
                    return (name, native) if kind == "record" or isinstance(branch, str) else native
            raise ValueError(f"{name!r} is not a type of this union")
        [branch] = self._branches(schema)
        kind = _kind(branch)
        if kind == "record":
            fields = {field["name"]: field["type"] for field in branch["fields"]}
            if unknown := sorted(set(value) - set(fields)):
                raise ValueError(f"unknown field(s) {', '.join(unknown)}")
            return {name: self._from_json(fields[name], item) for name, item in value.items()}
        if kind == "array":
            return [self._from_json(branch["items"], item) for item in value]
        if kind == "map":
            return {key: self._from_json(branch["values"], item) for key, item in value.items()}
        if kind in ("bytes", "fixed"):
            return value.encode("latin-1")
        return float(value) if value in ("NaN", "Infinity", "-Infinity") and kind != "string" else value

    def _read(self, data: bytes) -> Any:
        stream = io.BytesIO(data)
        try:
            value = self._fastavro.schemaless_reader(
                stream, self._schema, None, return_record_name=True, return_record_name_override=True
            )
        except Exception as e:
            raise ValueError(f"the payload does not fit the schema: {type(e).__name__}: {e}") from None
        if stream.read(1):
            raise ValueError("the payload does not fit the schema: there is more data than it describes")
        return value

    def _write(self, native: Any) -> bytes:
        stream = io.BytesIO()
        self._fastavro.schemaless_writer(stream, self._schema, native)
        return stream.getvalue()

    def _branches(self, schema: Any) -> list[Any]:
        """The types a value of ``schema`` may have, with names looked up."""
        if isinstance(schema, list):
            return [branch for item in schema for branch in self._branches(item)]
        if isinstance(schema, str) and schema in self._named:
            return [self._named[schema]]
        return [schema]

    def _fit(self, schema: Any, value: Any, keys: Keys) -> Any:
        if value == REDACTED:
            return self._blank(schema)
        if isinstance(schema, list):
            if isinstance(value, dict):  # the name of the type, and the value
                named = {self._name(branch): branch for branch in self._branches(schema)}
                return {
                    k: self._fit(named[k], item, keys) if k in named else item for k, item in value.items()
                }
            return value
        [branch] = self._branches(schema)
        kind = _kind(branch)
        if kind == "record" and isinstance(value, dict):
            types = {field["name"]: field["type"] for field in branch["fields"]}
            return {k: self._fit(types[k], item, keys) if k in types else item for k, item in value.items()}
        if kind == "map" and isinstance(value, dict):
            return {k: self._fit(branch["values"], item, keys) for k, item in value.items()}
        if kind == "array" and isinstance(value, list):
            return [self._fit(branch["items"], item, keys) for item in value]
        if kind in ("bytes", "fixed") and isinstance(value, str):  # each character stands for a byte
            data = value.encode("latin-1")
            masked = redact_bytes(data, keys)
            if masked == data:
                return value
            return self._blank(branch) if kind == "fixed" else masked.decode("latin-1")
        return value

    def _blank(self, schema: Any) -> Any:
        """The JSON of a value that fits ``schema`` and tells nothing: the marker for a string, null, 0..."""
        branches = self._branches(schema)
        kinds = [_kind(branch) for branch in branches]
        if isinstance(schema, list):
            if "string" not in kinds and "null" in kinds:
                return None
            # Not a record if there is a choice, as it may hold itself.
            simple = [i for i, kind in enumerate(kinds) if kind != "record"]
            branch = branches[kinds.index("string") if "string" in kinds else (simple or [0])[0]]
            return {self._name(branch): self._blank(branch)}
        [branch], [kind] = branches, kinds
        if kind == "string":
            is_uuid = isinstance(branch, dict) and branch.get("logicalType") == "uuid"
            return "00000000-0000-0000-0000-000000000000" if is_uuid else REDACTED
        if kind == "record":
            return {field["name"]: self._blank(field["type"]) for field in branch["fields"]}
        if kind == "enum":
            return branch["symbols"][0]
        if kind == "fixed":
            return "\0" * branch["size"]
        return {"null": None, "boolean": False, "bytes": "", "array": [], "map": {}}.get(kind, 0)

    @staticmethod
    def _name(branch: Any) -> str:
        """How the JSON encoding calls a type of a union."""
        kind = _kind(branch)
        return branch["name"] if kind in ("record", "enum", "fixed") else kind


def _kind(schema: Any) -> str:
    return schema["type"] if isinstance(schema, dict) else schema


CODECS: dict[str, Callable[[str], Codec]] = {"protobuf": ProtobufCodec, "avro": AvroCodec}
