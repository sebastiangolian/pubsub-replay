# Changelog

## 0.2.0

### Added

- `tap --filter` and `tap --since`.
- Payloads of topics with a protobuf or Avro schema are recorded as JSON that can be edited and redacted.
- Push delivery with retries (`--attempts`, `--min-backoff`, `--max-backoff`), `--ack-deadline`, `--concurrency`,
  `--dead-letter`, `--header` and `--no-wrapper`.
- `replay --set PATH=VALUE`.
- `show --select` and `show --full`.
- `--where PATH=VALUE` in `show` and `replay` picks messages by an attribute or a value in the payload.
- `replay_events` for Python, also as a pytest fixture.
- `record --append` and `--overwrite`, the same for `tap`.
- Topics and subscriptions can be given by name in `record` and `replay`.

### Changed

- `--redact` takes several keys separated by commas and warns about one that no message had. An empty key is an error.
- `replay --topic` sends messages with different ordering keys at the same time. The order within a key is kept; pass
  `--delay` to send one by one in the order of the file.
- Large recordings need about a fifth of the memory and are read and shown faster.
- `--redact user_email` also masks `userEmail`, `User-Email` and so on, and looks into strings that hold JSON.
- An empty option value, such as `--emulator "$UNSET"`, is an error. It used to mean Google Cloud.
- `record` and `tap` refuse a file that already holds messages unless `--append` or `--overwrite` is passed.
- `replay --push` exits with 1 when a message was not acked. Only status 200, 201, 202 and 204 is an ack, redirects
  are not followed, and the consumer has 10 seconds to answer instead of 30.
- Mistakes in a recording, such as a misspelled field or bad base64, are errors that name the line.
- A recording line without `encoding` is JSON or text. It used to be read as base64.

### Fixed

- A second Ctrl+C during `replay --push --concurrency` did not quit until the consumer had answered.
- After Ctrl+C, `replay --push --concurrency` wrote messages to the dead letters that the consumer had acked meanwhile.
- A payload with a `google.protobuf.Any` was not decoded, unless its type happened to be loaded already.
- `--redact` on a topic with the JSON encoding of a schema gave messages that the topic did not accept back.
- `--redact` missed JSON inside a `bytes` field of a schema, some records in an Avro union, protobuf extensions, and
  strings that hold several JSON values, a byte order mark, an unpaired surrogate or very deep JSON.
- A script that waited for the first line of `tap` got it only with the first message.
- `topics --match` also matched the project id.
- `record` failed on a subscription whose topic was deleted.
- `cleanup` stopped at the first subscription that was already gone.
- `--redact` left a value in the file when its JSON object had a repeated key, and altered long numbers.
- When Pub/Sub stopped answering, `tap` and `record` went silent. They now say so and go on once it answers.
- A tap that ended with an error did not say how much it had recorded.
- After `record` without `--ack`, the subscription's consumer had to wait for the ack deadline to get the messages.
- Control characters in a message went to the terminal as they were.
- `cleanup` did not say that it also ends taps that are still running.
- A `record` that failed emptied the file it was pointed at.
- With expired credentials, or without the emulator running, every command hung.
- JSON that Python cannot hold exactly was changed on the way, and an unpaired surrogate ended the recording.
- `--redact` said nothing about payloads it could not read.
- Copies of a hand-written message made with `--duplicate` had different message ids.
- A message with an attribute named `topic` or `data` could not be published, and one named `timeout` was dropped.
- A message was listed as recorded before it was in the file, so Ctrl+C could lose it.
- `kill` or a closed terminal left the temporary subscription of a `tap` behind.
- `replay --topic` is much faster, because it publishes in batches.

## 0.1.0

- `topics`, `tap`, `cleanup`, `record`, `show` and `replay`, regional endpoints.
