"""Payloads of topics with a Pub/Sub schema: from binary protobuf or Avro to editable JSON, and back.

The work is done by grpcio-tools (which holds the protobuf compiler) and fastavro, installed with the
``schemas`` extra and imported only when a message needs them.
"""

from __future__ import annotations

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

from .redaction import REDACTED, Keys, plain_name, redact_text


class Codec(Protocol):
    def decode(self, data: bytes) -> Any: ...
    def encode(self, value: Any) -> bytes: ...
    def redact(self, data: bytes, keys: Keys) -> bytes: ...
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

    What is not masked stays as it was written: names, enum numbers, 64-bit integers as strings or not.
    """
    written = json.loads(data)
    packed = codec.encode(written)
    masked = _merge(written, codec.decode(packed), codec.decode(codec.redact(packed, keys)), keys)
    codec.encode(masked)  # raises if it does not fit after all
    return json.dumps(masked).encode()


def _merge(written: Any, before: Any, after: Any, keys: Keys) -> Any:
    """Apply to ``written`` what changed from ``before`` to ``after``: the same message in our spelling."""
    if before == after:
        return written
    if isinstance(written, dict) and isinstance(before, dict) and isinstance(after, dict):
        names = {plain_name(name): name for name in before}
        merged = {}
        for key, value in written.items():
            name = key if key in before else names.get(plain_name(key))
            if name in after:
                merged[key] = _merge(value, before[name], after[name], keys)
            elif name is None and key not in keys:  # a default value, left out of ``before``
                merged[key] = value
        return merged
    if isinstance(written, list) and isinstance(before, list) and isinstance(after, list):
        if len(written) == len(before) == len(after):
            return [_merge(*items, keys) for items in zip(written, before, after, strict=True)]
    return after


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

        if not isinstance(value, dict):
            raise ValueError("a protobuf message must be a JSON object")
        try:
            message = ParseDict(value, self._message(), descriptor_pool=self._pool)
            return message.SerializeToString(deterministic=True)
        except (ParseError, AttributeError, TypeError) as e:
            raise ValueError(f"the data does not fit the schema: {e}") from None

    def redact(self, data: bytes, keys: Keys) -> bytes:
        from google.protobuf.message import EncodeError

        message = self._parse(data)
        self._redact(message, keys)
        try:
            redacted = message.SerializeToString(deterministic=True)
        except EncodeError as e:  # a field that proto2 requires
            raise ValueError(f"the schema needs a redacted field: {e}") from None
        # JSON also shows what is packed inside a google.protobuf.Any, where the fields were not looked at.
        if _is_exposed(self.decode(redacted), keys):
            raise ValueError("a value to redact is packed inside another message")
        return redacted

    def survives(self, data: bytes) -> bool:
        # Fields the schema does not know are kept by the parser but not by JSON.
        return self._parse(data).SerializeToString(deterministic=True) == self.encode(self.decode(data))

    def _parse(self, data: bytes) -> Any:
        from google.protobuf.message import DecodeError

        try:
            return self._message.FromString(data)
        except DecodeError as e:
            raise ValueError(f"the payload does not fit the schema: {e}") from None

    def _redact(self, message: Any, keys: Keys) -> None:
        for field, value in message.ListFields():
            is_map = field.message_type is not None and field.message_type.GetOptions().map_entry
            repeated = not is_map and hasattr(value, "append" if field.message_type is None else "add")
            if field.name in keys or field.json_name in keys:
                if field.type != field.TYPE_STRING:
                    message.ClearField(field.name)  # no marker fits a number, so leave the field out
                elif repeated:
                    value[:] = [REDACTED] * len(value)
                else:
                    setattr(message, field.name, REDACTED)
            elif is_map:
                self._redact_map(field, value, keys)
            elif field.type == field.TYPE_STRING:
                if repeated:
                    value[:] = [redact_text(item, keys) for item in value]
                else:
                    setattr(message, field.name, redact_text(value, keys))
            elif field.message_type is not None:
                for item in value if repeated else [value]:
                    self._redact(item, keys)

    def _redact_map(self, field: Any, entries: Any, keys: Keys) -> None:
        value_field = field.message_type.fields_by_name["value"]
        for key in list(entries):
            if str(key) in keys:
                if value_field.type == value_field.TYPE_STRING:
                    entries[key] = REDACTED
                else:
                    del entries[key]
            elif value_field.message_type is not None:
                self._redact(entries[key], keys)
            elif value_field.type == value_field.TYPE_STRING:
                entries[key] = redact_text(entries[key], keys)


def _is_exposed(value: Any, keys: Keys) -> bool:
    if isinstance(value, list):
        return any(_is_exposed(item, keys) for item in value)
    if not isinstance(value, dict):
        return False
    return any(
        any(item != REDACTED for item in (v if isinstance(v, list) else [v]))
        if k in keys
        else _is_exposed(v, keys)
        for k, v in value.items()
    )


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
        self._named: dict[str, Any] = {}
        try:
            self._schema = fastavro.parse_schema(json.loads(definition), self._named)
        except (ValueError, KeyError, fastavro.schema.SchemaParseException) as e:
            raise ValueError(f"cannot read the Avro schema: {e}") from None

    def decode(self, data: bytes) -> Any:
        text = io.StringIO()
        self._fastavro.json_writer(text, self._schema, [self._read(data)])
        return json.loads(text.getvalue(), parse_constant=str)  # NaN is not JSON, "NaN" is

    def encode(self, value: Any) -> bytes:
        try:
            return self._write(self._from_json(self._schema, value))
        except Exception as e:  # fastavro lets all kinds of errors through for data of the wrong shape
            raise ValueError(f"the data does not fit the schema: {type(e).__name__}: {e}") from None

    def redact(self, data: bytes, keys: Keys) -> bytes:
        return self._write(self._redact(self._schema, self._read(data), keys))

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
                if name == (branch["name"] if kind in ("record", "enum", "fixed") else kind):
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

    def _redact(self, schema: Any, value: Any, keys: Keys) -> Any:
        if isinstance(value, str) and "string" in map(_kind, self._branches(schema)):
            return redact_text(value, keys)
        if isinstance(value, tuple):  # one record of several in a union, with its name
            name, record = value
            [branch] = [b for b in self._branches(schema) if isinstance(b, dict) and b.get("name") == name]
            return name, self._redact(branch, record, keys)
        for branch in self._branches(schema):
            kind = _kind(branch)
            if (
                kind == "record"
                and isinstance(value, dict)
                and {f["name"] for f in branch["fields"]} == set(value)
            ):
                return {
                    field["name"]: self._blank(field["type"])
                    if field["name"] in keys
                    else self._redact(field["type"], value[field["name"]], keys)
                    for field in branch["fields"]
                }
            if kind == "array" and isinstance(value, list):
                return [self._redact(branch["items"], item, keys) for item in value]
            if kind == "map" and isinstance(value, dict):
                return {
                    k: self._blank(branch["values"]) if k in keys else self._redact(branch["values"], v, keys)
                    for k, v in value.items()
                }
        return value

    def _blank(self, schema: Any) -> Any:
        """A value that fits ``schema`` and tells nothing: the marker for a string, else null, 0, []..."""
        branches = self._branches(schema)
        kinds = [_kind(branch) for branch in branches]
        if "string" in kinds:
            branch = branches[kinds.index("string")]
            is_uuid = isinstance(branch, dict) and branch.get("logicalType") == "uuid"
            return "00000000-0000-0000-0000-000000000000" if is_uuid else REDACTED
        if "null" in kinds:
            return None
        branch, kind = branches[0], kinds[0]
        if kind == "record":
            record = {field["name"]: self._blank(field["type"]) for field in branch["fields"]}
            return (branch["name"], record) if kinds.count("record") > 1 else record
        if kind == "enum":
            return branch["symbols"][0]
        if kind == "fixed":
            return bytes(branch["size"])
        return {"boolean": False, "bytes": b"", "array": [], "map": {}}.get(kind, 0)


def _kind(schema: Any) -> str:
    return schema["type"] if isinstance(schema, dict) else schema


CODECS: dict[str, Callable[[str], Codec]] = {"protobuf": ProtobufCodec, "avro": AvroCodec}
