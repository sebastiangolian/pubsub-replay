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

REDACTED = "***REDACTED***"


class Codec(Protocol):
    def decode(self, data: bytes) -> Any: ...
    def encode(self, value: Any) -> bytes: ...
    def redact(self, data: bytes, keys: set[str]) -> bytes: ...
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


class ProtobufCodec:
    def __init__(self, definition: str):
        import grpc_tools  # noqa: F401  (only to fail early when it is not installed)
        from google.protobuf import descriptor_pb2, descriptor_pool, message_factory

        files = descriptor_pb2.FileDescriptorSet.FromString(_compile_proto(definition))
        pool = descriptor_pool.DescriptorPool()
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
            return MessageToDict(self._parse(data), preserving_proto_field_name=True)
        except TypeError as e:  # google.protobuf.Any holding a type that the schema does not define
            raise ValueError(f"the payload does not fit the schema: {e}") from None

    def encode(self, value: Any) -> bytes:
        from google.protobuf.json_format import ParseDict, ParseError

        if not isinstance(value, dict):
            raise ValueError("a protobuf message must be a JSON object")
        try:
            return ParseDict(value, self._message()).SerializeToString(deterministic=True)
        except (ParseError, AttributeError, TypeError) as e:
            raise ValueError(f"the data does not fit the schema: {e}") from None

    def redact(self, data: bytes, keys: set[str]) -> bytes:
        message = self._parse(data)
        self._redact(message, keys)
        return message.SerializeToString(deterministic=True)

    def survives(self, data: bytes) -> bool:
        # Fields the schema does not know are kept by the parser but not by JSON.
        return self._parse(data).SerializeToString(deterministic=True) == self.encode(self.decode(data))

    def _parse(self, data: bytes) -> Any:
        from google.protobuf.message import DecodeError

        try:
            return self._message.FromString(data)
        except DecodeError as e:
            raise ValueError(f"the payload does not fit the schema: {e}") from None

    def _redact(self, message: Any, keys: set[str]) -> None:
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
            elif field.message_type is not None:
                for item in value if repeated else [value]:
                    self._redact(item, keys)

    def _redact_map(self, field: Any, entries: Any, keys: set[str]) -> None:
        value_field = field.message_type.fields_by_name["value"]
        for key in list(entries):
            if str(key) in keys:
                if value_field.type == value_field.TYPE_STRING:
                    entries[key] = REDACTED
                else:
                    del entries[key]
            elif value_field.message_type is not None:
                self._redact(entries[key], keys)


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
        return json.loads(text.getvalue())

    def encode(self, value: Any) -> bytes:
        try:
            [native] = self._fastavro.json_reader(io.StringIO(json.dumps(value)), self._schema)
            return self._write(native)
        except Exception as e:  # fastavro lets all kinds of errors through for data of the wrong shape
            raise ValueError(f"the data does not fit the schema: {type(e).__name__}: {e}") from None

    def redact(self, data: bytes, keys: set[str]) -> bytes:
        return self._write(self._redact(self._schema, self._read(data), keys))

    def survives(self, data: bytes) -> bool:
        return self._read(self.encode(self.decode(data))) == self._read(data)

    def _read(self, data: bytes) -> Any:
        stream = io.BytesIO(data)
        try:
            value = self._fastavro.schemaless_reader(stream, self._schema, None)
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

    def _redact(self, schema: Any, value: Any, keys: set[str]) -> Any:
        for branch in self._branches(schema):
            kind = branch["type"] if isinstance(branch, dict) else branch
            if kind == "record" and isinstance(value, dict):
                for field in branch["fields"]:
                    if field["name"] in keys and field["name"] in value:
                        value[field["name"]] = self._blank(field["type"])
                    elif field["name"] in value:
                        value[field["name"]] = self._redact(field["type"], value[field["name"]], keys)
            elif kind == "array" and isinstance(value, list):
                value = [self._redact(branch["items"], item, keys) for item in value]
            elif kind == "map" and isinstance(value, dict):
                value = {
                    k: self._blank(branch["values"]) if k in keys else self._redact(branch["values"], v, keys)
                    for k, v in value.items()
                }
        return value

    def _blank(self, schema: Any) -> Any:
        """A value that fits ``schema`` and tells nothing: the marker for a string, else null, 0, []..."""
        branches = self._branches(schema)
        kinds = [branch["type"] if isinstance(branch, dict) else branch for branch in branches]
        if "string" in kinds:
            return REDACTED
        if "null" in kinds:
            return None
        branch, kind = branches[0], kinds[0]
        if kind == "record":
            return {field["name"]: self._blank(field["type"]) for field in branch["fields"]}
        if kind == "enum":
            return branch["symbols"][0]
        if kind == "fixed":
            return bytes(branch["size"])
        return {"boolean": False, "bytes": b"", "array": [], "map": {}}.get(kind, 0)


CODECS: dict[str, Callable[[str], Codec]] = {"protobuf": ProtobufCodec, "avro": AvroCodec}
