# pubsub-replay

[![CI](https://github.com/sebastiangolian/pubsub-replay/actions/workflows/ci.yml/badge.svg)](https://github.com/sebastiangolian/pubsub-replay/actions/workflows/ci.yml)

Record, inspect and replay Google Cloud Pub/Sub messages for local testing.

Pub/Sub's own [seek](https://cloud.google.com/pubsub/docs/replay-overview) replays messages in the cloud, but you
cannot edit them, and it does not help when the consumer runs on your laptop. `pubsub-replay`

- **records** messages of a live topic, without taking them from its consumers, into a JSONL file that you can read
  and edit, protobuf and Avro payloads included,
- **replays** them to the [emulator](https://cloud.google.com/pubsub/docs/emulator), a real topic, or straight to
  a push endpoint on your machine,
- **tests the consumer** with duplicates, a shuffled order, concurrent deliveries and retries, from the command line
  or from [pytest](#in-tests).

> Status: early. The file format and options may still change, see the [changelog](CHANGELOG.md).

## Install

Python 3.11 or newer. The package is not on PyPI yet:

```bash
pip install "pubsub-replay[schemas] @ git+https://github.com/sebastiangolian/pubsub-replay"
```

The `schemas` extra is only needed for [topics with a schema](#topics-with-a-schema).

## Try it without the cloud

The repository has a small [example recording](examples/course-events.jsonl):

```console
$ pubsub-replay show examples/course-events.jsonl
[0] 2026-11-28T09:00:00Z id=1001 key=course-42 attrs={'event': 'course.created'}
    {"course_id": "course-42", "title": "Algebra 1", "owner": "***REDACTED***"}
[1] 2026-11-28T09:00:05Z id=1002 key=course-42 attrs={'event': 'course.published'}
    {"course_id": "course-42", "version": 2}
2 message(s)

$ pubsub-replay replay examples/course-events.jsonl --push http://localhost:8080/pubsub/push --attempts 3
[1/2] 1001: HTTP 500 (nack), attempt 1 of 3, next in 1 s [3 ms]
[1/2] 1001: HTTP 204 (ack), attempt 2 of 3 [2 ms]
[2/2] 1002: HTTP 204 (ack), attempt 1 of 3 [2 ms]
2 message(s): 2 acked, 0 not acked; 3 delivery attempt(s)
```

The second message waited for the first one, because they share an ordering key.

## Record

```bash
pubsub-replay topics --project my-proj                                 # topics and their subscriptions
pubsub-replay tap --project my-proj                                    # pick a topic from a list and record it
pubsub-replay tap course-events --project my-proj -o events.jsonl --max 20 --redact email
pubsub-replay tap course-events --project my-proj --filter 'attributes.event = "course.created"' --since 1h
```

`tap` creates a temporary subscription that gets its own copy of each message, so the running consumers lose nothing.
Start it, then trigger the flow in your app. It stops after `--max` messages (100), after `--idle-timeout` seconds
without any, or with Ctrl+C, and then deletes the subscription.

- It sees messages published after it starts. `--since` (`15m`, `2h`, `2026-01-31T12:00`) also brings back older ones,
  if the topic has [message retention](https://cloud.google.com/pubsub/docs/topic-message-retention).
- `--filter` takes the [filter syntax](https://cloud.google.com/pubsub/docs/subscription-message-filter) of Pub/Sub
  subscriptions, which looks at attributes only.
- The subscription is named `pubsub-replay-tap-<topic>-<id>`. If the process dies before it can delete it, run
  `pubsub-replay cleanup --project my-proj`; Pub/Sub also removes it after a day without activity. `cleanup` lists
  every tap of the project with its start, including those that other people are running, and asks before deleting.

`record` pulls from a subscription that already exists:

```bash
pubsub-replay record debug-sub --project my-proj -o events.jsonl --max 50
```

Messages are not acked unless you pass `--ack`, so they stay there. The subscription's own consumer does not get them
while `record` runs; it hands them back when it ends.

Then look at what you have, and edit the file in any editor:

```bash
pubsub-replay show events.jsonl
pubsub-replay show events.jsonl --select 3 --full
pubsub-replay show events.jsonl --where attributes.event=course.created
```

## Replay

```bash
pubsub-replay replay events.jsonl --topic courses --project local --emulator localhost:8085
pubsub-replay replay events.jsonl --push http://localhost:8080/pubsub/push

# copies that arrive at the same time, in random order
pubsub-replay replay events.jsonl --push http://localhost:8080/pubsub/push --duplicate 5 --concurrency 5 --shuffle

# retries, with what was never acked saved for another try
pubsub-replay replay events.jsonl --push http://localhost:8080/pubsub/push --attempts 5 --dead-letter failed.jsonl

# only some messages, with a value changed and new ids for a consumer that skips the ids it has seen
pubsub-replay replay events.jsonl --push http://localhost:8080/pubsub/push --select 0,2-4 \
    --set data.course_id=c-1 --set message_id=
```

- `--select` picks messages by the numbers that `show` prints, `--where PATH=VALUE` by a value in them. Several
  `--where` have to match all.
- `--set PATH=VALUE` changes a value in every message. In `data` it is read as JSON if possible: `7` is a number, `"7"`
  a string.
- A path is `data.<path>` (list items by number), `attributes.<name>`, `ordering_key`, `message_id` or `publish_time`.
- `--dry-run` prints what would be sent, `--delay SEC` waits between messages, and `--seed N` repeats the same shuffle.

See `pubsub-replay replay --help` for all options.

### Push delivery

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
  `--dead-letter FILE` records those messages, so you can fix the consumer and replay just them. After Ctrl+C it also
  gets the messages that were still waiting. Answers to what was already sent still count; press Ctrl+C again to quit
  without them.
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

The options are those of the command: `select`, `where={"attributes.event": "enrolled"}`,
`set={"data.course_id": "c-1"}`, `duplicate`, `shuffle`, `seed`, `concurrency`, `attempts`, `headers`, `wrapped=False`
and so on. Each delivery has the `event`, `acked`, the HTTP
`status` and the number of the last `attempt`. Outside pytest, use `from pubsub_replay import replay_events`; it
also takes a list of `Event` objects instead of a file.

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

## Masking personal data

`tap` and `record` take `--redact KEY[,KEY...]` and mask the values of these keys before anything is written to disk:

```bash
pubsub-replay tap logins --project my-proj -o logins.jsonl --redact email,phone
```

- It looks at attributes and at every level of a JSON payload, also inside strings that hold JSON. `user_email` stands
  for `userEmail` and `User-Email` as well.
- Payloads of [topics with a schema](#topics-with-a-schema) are covered too, and stay valid for their topic: a value
  that is not a string is left out or blanked, for example with 0. A payload with no valid masked form is replaced as
  a whole.
- A string that is not quite JSON but has such a key in it, for example a line of a log, is masked as a whole.
- Only values are masked, and only by the name of their key. An address in the middle of a sentence stays, and so do the
  ordering key, names of keys, and values encoded in another way, such as base64 in a string.
- A warning tells you about a key that no message had, which may be a typo, and about payloads that it cannot read, such
  as binary ones without a schema. Look at the recording before you share it.

In this repository, recordings are git-ignored (`*.jsonl`) because they can contain real data; do the same in yours.

## Topics with a schema

Messages of a topic with a [Pub/Sub schema](https://cloud.google.com/pubsub/docs/schemas) are often binary. With
the `schemas` extra installed, `tap` and `record` download the schema and store such payloads as JSON that you can
read, edit and `--redact`. This works for protobuf and Avro and needs `pubsub.schemas.get`. The schema goes into the
recording too, so replaying needs no access to it:

```json
{"schema": "projects/my-proj/schemas/login@8b53e4a6", "type": "protobuf", "definition": "syntax = \"proto3\"; message Login { string user_id = 1; }"}
{"message_id": "7", "attributes": {"event": "on-login"}, "encoding": "protobuf", "schema": "projects/my-proj/schemas/login@8b53e4a6", "data": {"user_id": "u1"}}
```

If the topic uses the JSON encoding of its schema, payloads are recorded as plain JSON. `--redact` then
needs the schema only to keep them valid; without access to it, it masks them all the same and says so.

If a payload would lose something on the way to JSON and back, or the schema cannot be used, the message is stored
as `base64` with a warning.

Pub/Sub adds `googclient_schemaname`, `googclient_schemaencoding` and `googclient_schemarevisionid` to these
messages, and they end up in the recording. It rejects attribute keys that start with `goog` on publish, so
`replay --topic` leaves them out and lists them in its output. `--push` still sends them, as real push deliveries do.

## Projects, credentials and the emulator

- `replay --topic` keeps the order of messages that share an ordering key and sends different keys at the same time.
  With `--delay` it sends one message at a time, in the order of the file.
- Topics and subscriptions can be given by name or as a full path (`projects/<project>/topics/<name>`). For a name,
  `--project` says where it is and defaults to `$GOOGLE_CLOUD_PROJECT`.
- Google Cloud is reached with Application Default Credentials: `gcloud auth application-default login`.
- `--emulator HOST:PORT` works with the emulator instead. It sets `PUBSUB_EMULATOR_HOST`, which you can also export
  yourself. While it is set, every command talks to the emulator, so unset it before working with a real project.

| Command | Permissions |
| --- | --- |
| `topics` | `pubsub.topics.list`, `pubsub.subscriptions.list` |
| `tap`, `cleanup` | `roles/pubsub.editor` on the project, to create and delete the subscription |
| `record` | `roles/pubsub.subscriber` |
| `replay --topic` | `roles/pubsub.publisher` |

### Regional endpoints

A topic whose message storage policy enforces it in transit accepts publish and pull only through the regional
endpoint of an allowed region, e.g. `europe-west3-pubsub.googleapis.com`. `tap`, `record` and `replay --topic` read
the topic's policy and switch to that endpoint on their own, and say so. Reading the policy needs
`pubsub.topics.get` (and `pubsub.subscriptions.get` for `record`); without them, pass `--region` yourself.

## Development

```bash
make setup            # .venv with the package and dev tools (PYTHON=... to choose the interpreter)
make test             # unit tests
make lint             # ruff and mypy
make test-emulator    # all tests, end-to-end ones included; starts the emulator in Docker if none is running
make emulator-up      # keep an emulator running on localhost:8085; stop it with make emulator-down
```
