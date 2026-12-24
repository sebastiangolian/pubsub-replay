# pubsub-replay

Record, inspect and replay Google Cloud Pub/Sub messages for local testing.

Pub/Sub's own [seek](https://cloud.google.com/pubsub/docs/replay-overview) replays messages in the cloud, but you
cannot edit them, and it does not help when the consumer runs on your laptop. `pubsub-replay` saves messages to a
plain JSONL file that you can read and edit, then sends them again to the
[emulator](https://cloud.google.com/pubsub/docs/emulator), a real topic, or straight to a push endpoint. It can also
send duplicates, shuffle the order, or add delays, so you can test idempotency and retries.

> Status: MVP sketch. The file format and flags may still change.

## Install

```bash
make setup                 # .venv with the package and dev tools (Python 3.11+, PYTHON=... to override)
source .venv/bin/activate
pubsub-replay --help
```

## Usage

```bash
# 1. See what the project has.
pubsub-replay topics --project my-proj

# 2. Tap a live topic: pick it from a numbered list (type text to filter), then trigger the flow in your app.
#    A temporary subscription gets its own copy of each new message, so the running consumers lose nothing.
#    It is deleted when you stop (Ctrl+C, --max, or --idle-timeout).
pubsub-replay tap --project my-proj --redact email
pubsub-replay tap course-events --project my-proj -o events.jsonl --max 20

#    Record only some messages, or also those from the last hour if the topic retains messages.
pubsub-replay tap course-events --project my-proj --filter 'attributes.event = "course.created"' --since 1h

#    If a tap was killed before it could clean up, delete what it left behind.
pubsub-replay cleanup --project my-proj

#    Or record from an existing subscription. Messages are not acked by default, so they stay there,
#    but they are held back from that subscription's consumer until their ack deadline passes.
pubsub-replay record debug-sub --project my-proj -o events.jsonl --max 50 --redact email

# 3. Inspect, then edit events.jsonl in any editor.
pubsub-replay show events.jsonl

# 4. Replay to a topic (in the emulator here) ...
pubsub-replay replay events.jsonl --topic projects/local/topics/courses --emulator localhost:8085

# ... or POST straight to a push endpoint, three times each, in random order.
pubsub-replay replay events.jsonl --push http://localhost:8080/pubsub/push --duplicate 3 --shuffle --seed 1

# 5. Test how the consumer copes: copies that arrive at the same time, retries, and what is left over.
pubsub-replay replay events.jsonl --push http://localhost:8080/pubsub/push --duplicate 5 --concurrency 5
pubsub-replay replay events.jsonl --push http://localhost:8080/pubsub/push --attempts 5 --dead-letter failed.jsonl

# Change a value on the way out. An empty message_id gives each message a new id, for consumers that skip known ids.
pubsub-replay replay events.jsonl --push http://localhost:8080/pubsub/push --set data.course_id=c-1 --set message_id=
```

| Command | Options |
| --- | --- |
| `topics` | `--project ID`, `--match TEXT`, `--emulator HOST:PORT` |
| `tap [TOPIC]` | `--project ID`, `--match TEXT` (narrows the pick list), `--filter EXPR`, `--since WHEN`, `-o FILE` (default `<topic>-<timestamp>.jsonl`), `--append` \| `--overwrite`, `--max N` (default 100), `--idle-timeout SEC` (default: until Ctrl+C), `--redact KEY`, `--raw`, `--region R`, `--emulator HOST:PORT` |
| `cleanup` | `--project ID`, `--yes` (do not ask), `--emulator HOST:PORT` |
| `record SUBSCRIPTION -o FILE` | `--project ID`, `--append` \| `--overwrite`, `--max N` (default 100), `--ack`, `--idle-timeout SEC` (stop after N seconds without messages), `--redact KEY` (repeatable), `--raw`, `--region R`, `--emulator HOST:PORT` |
| `show FILE` | `--width N` |
| `replay FILE --topic T \| --push URL` | `--project ID`, `--select 0,2-4,7-`, `--set PATH=VALUE` (repeatable), `--duplicate N`, `--shuffle`, `--seed N`, `--delay SEC`, `--dry-run`, `--region R`, `--emulator HOST:PORT` |
| `replay FILE --push URL` also takes | `--attempts N`, `--min-backoff SEC`, `--max-backoff SEC`, `--ack-deadline SEC`, `--concurrency N`, `--header 'NAME: VALUE'` (repeatable), `--no-wrapper`, `--dead-letter FILE`, `--subscription NAME` |

The `--emulator` option sets `PUBSUB_EMULATOR_HOST`, so you can also export that variable instead. When it is set,
every command talks to the emulator, so unset it before working with a real project.

Topics and subscriptions can be given by name or as a full path (`projects/<project>/topics/<name>`). For a name,
`--project` says where it is and defaults to `$GOOGLE_CLOUD_PROJECT`. Against real Pub/Sub, the commands use Application Default
Credentials (`gcloud auth application-default login`). `topics` needs `pubsub.topics.list` and
`pubsub.subscriptions.list` permissions, `tap` needs `roles/pubsub.editor` on the project to create and delete its
subscription, and `record` needs `roles/pubsub.subscriber`. A tap subscription is named `pubsub-replay-tap-<topic>-<id>`
and labeled `created-by=pubsub-replay-tap`. If it cannot be deleted, for example because the process was killed,
Pub/Sub removes it after one day without activity, or `cleanup` removes it right away. A tap only sees messages
published after it starts, unless `--since` (e.g. `15m`, `2h`, `2026-01-31T12:00`) brings back older ones from a
topic with [message retention](https://cloud.google.com/pubsub/docs/topic-message-retention). `--filter` takes the
[filter syntax](https://cloud.google.com/pubsub/docs/subscription-message-filter) of Pub/Sub subscriptions, which
looks at attributes only.

### Regional endpoints

A topic whose message storage policy enforces it in transit accepts publish and pull only through the regional
endpoint of an allowed region, e.g. `europe-west3-pubsub.googleapis.com`. `tap`, `record` and `replay --topic` read
the topic's policy and switch to that endpoint on their own, and say so. Reading the policy needs
`pubsub.topics.get` (and `pubsub.subscriptions.get` for `record`); without them, pass `--region` yourself.

### Topics with a schema

Messages of a topic with a [Pub/Sub schema](https://cloud.google.com/pubsub/docs/schemas) are often binary. With
`pip install 'pubsub-replay[schemas]'`, `tap` and `record` download the schema and store such payloads as JSON that
you can read, edit and `--redact`. This works for protobuf and Avro and needs `pubsub.schemas.get`. The schema goes
into the recording too, so replaying needs no access to it:

```json
{"schema": "projects/my-proj/schemas/login@8b53e4a6", "type": "protobuf", "definition": "syntax = \"proto3\"; message Login { string user_id = 1; }"}
{"message_id": "7", "attributes": {"event": "on-login"}, "encoding": "protobuf", "schema": "projects/my-proj/schemas/login@8b53e4a6", "data": {"user_id": "u1"}}
```

If a payload would lose something on the way to JSON and back, or the schema cannot be used, the message is stored
as `base64` with a warning.

Pub/Sub adds `googclient_schemaname`, `googclient_schemaencoding` and `googclient_schemarevisionid` to these
messages, and they end up in the recording. It rejects attribute keys that start with `goog` on publish, so
`replay --topic` leaves them out and lists them in its output. `--push` still sends them, as real push deliveries do.

## Recording format

Each line holds one message, see [examples/course-events.jsonl](examples/course-events.jsonl):

```json
{"message_id": "1001", "publish_time": "2026-11-28T09:00:00Z", "ordering_key": "course-42", "attributes": {"event": "course.created"}, "encoding": "json", "data": {"course_id": "course-42"}}
```

- `encoding` says how `data` is stored. `json` means a parsed JSON object or array, so you can edit it directly.
  `text` means a UTF-8 string. `protobuf` and `avro` are for [topics with a schema](#topics-with-a-schema).
  `base64` is used for anything else, or for every message with `--raw`.
- A `json` payload is written back without whitespace when it is replayed. The value stays the same, but the bytes
  can differ. Record with `--raw` if the exact bytes matter. JSON that would not survive the round trip, such as
  numbers with more digits than a float holds or repeated keys, is stored as `text`.
- Only `data` is required, so you can also write messages by hand. Without `encoding`, an object or array is `json`
  and a string is `text`. A misspelled field or a value of the wrong type is an error that names the line.
- Blank lines and lines that start with `//` are skipped, which lets you turn off a message without deleting it.
- `record` and `tap` do not touch a file that already holds messages unless you pass `--append` or `--overwrite`,
  and even then only once the first message arrives.
- `--redact KEY` masks that key in attributes and anywhere in JSON payloads and those with a schema, before
  anything is written to disk. A value in a schema that is not a string is left out or blanked instead. It cannot
  look inside other payloads and warns when it meets one.
  Recordings are git-ignored by default (`*.jsonl`) because they can contain real data.

## Push delivery

`--push` sends the same JSON envelope that a Pub/Sub push subscription POSTs: `message.data` (base64),
`attributes`, `messageId`/`message_id`, `publishTime`/`publish_time`, `orderingKey`, and `subscription`. With
`--no-wrapper` the body is the bare payload, and the attributes and metadata (`x-goog-pubsub-message-id` and so on)
are HTTP headers, as with payload unwrapping.

- **Ack and nack.** Status 200, 201, 202 or 204 is an ack. Any other status, a redirect, a broken connection, or no
  answer within `--ack-deadline` seconds (10 by default) is a nack.
- **Retries.** `--attempts N` delivers a nacked message again, up to N times in all. The wait starts at
  `--min-backoff` (1 s) and doubles up to `--max-backoff` (60 s). Pub/Sub's own defaults are 10 and 600 s. The
  envelope then carries `deliveryAttempt`, as for a subscription with a dead letter topic.
- **Concurrency.** `--concurrency N` keeps up to N deliveries in flight. Together with `--duplicate` it shows whether
  the consumer handles copies of a message that arrive at the same time.
- **Ordering keys.** Messages with the same key are delivered one at a time, so a failing one holds back those
  behind it until it is acked or given up.
- **What is left.** The replay ends with a summary, and the exit code is 1 when a message was never acked.
  `--dead-letter FILE` records those messages, so you can fix the consumer and replay just them.
- **Authentication.** Pass any header yourself, for example for a Cloud Run service that requires a token:
  `--header "Authorization: Bearer $(gcloud auth print-identity-token)"`.

## In tests

Installing the package adds a `replay_events` fixture to pytest. It takes a recording from the folder of the test
file and delivers it to your app, through the test client of FastAPI, Starlette or Flask, or to a URL:

```python
from fastapi.testclient import TestClient
from myapp import app, enrollments

def test_duplicates_enroll_once(replay_events):
    deliveries = replay_events("enrolled.jsonl", TestClient(app), "/pubsub/push", duplicate=3)

    assert all(delivery.acked for delivery in deliveries)
    assert enrollments.count() == 1
```

The options are those of the command: `select`, `set={"data.course_id": "c-1"}`, `duplicate`, `shuffle`, `seed`,
`concurrency`, `attempts`, `headers`, `wrapped=False` and so on. Each delivery has the `event`, `acked`, the HTTP
`status` and the number of the last `attempt`. Outside pytest, use `from pubsub_replay import replay_events`; it
also takes a list of `Event` objects instead of a file.

## Development

```bash
make test             # unit tests
make lint             # ruff
make test-emulator    # all tests, end-to-end ones included; starts the emulator in Docker if none is running
make emulator-up      # keep an emulator running on localhost:8085; stop it with make emulator-down
```
