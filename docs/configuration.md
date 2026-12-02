# Configuration

One TOML file configures one data stream: Ingest, the WAL, and Convert. Both commands take the same file.

- Settings that describe the deployment have no default and are required.
- A setting may be left out where its absence has an obvious meaning, or where it has a sensible, that is universally applicable, default.
- Unknown keys are rejected, so a typo stops the start. `convert` logs the values it uses, defaults included.

The examples at the end are complete configs. A test parses each of them, so they always match the code.

## `[wal]`

Used by both processes.

| Setting | Type | Required | Meaning |
|---|---|---|---|
| `dir` | path | yes | Directory of the WAL segments. Created if missing. |
| `max_batch` | integer, at least 1 | yes | The most messages committed by one fsync and then acknowledged together. Set it at least as high as the broker's in-flight window. |

## `[mqtt]`

Used by Ingest.

| Setting | Type | Required | Meaning |
|---|---|---|---|
| `host` | text | yes | The broker's host name or address. |
| `port` | integer | yes | The broker's port. |
| `client_id` | text | yes | Stable and unique per instance. The broker keeps the session, and the unacknowledged messages, under this ID. |
| `topics` | list of text | yes | Topic filters to subscribe to, such as `["sensors/#"]`. At least one. |
| `keep_alive_secs` | integer | yes | The MQTT keep-alive interval in seconds. |
| `username`, `password` | text | no | Set both or neither. Without them, Ingest connects without authentication. |

## `[parquet]`

Used by Convert.

| Setting | Type | Required | Meaning |
|---|---|---|---|
| `dir` | path | yes | Where `convert` writes one Parquet file per sealed segment. Created if missing. Must differ from `wal.dir`. |
| `compression` | `"none"`, `"snappy"`, or `"zstd"` | no, default `"zstd"` | How Parquet pages are compressed. `snappy` is fast, `zstd` gives smaller files for a little more CPU. |

## The payload format: `[csv]` or `[json]`

Used by Convert. Exactly one of the two must be present.

| Setting | Type | Required | Meaning |
|---|---|---|---|
| `csv.delimiter` | one character | yes | Separates the values of a message. A message is a single line, and values cannot be quoted. |
| `json.explode` | JSON Pointer | no | An array in the message, such as `"/readings"`. Each element becomes one row. Without it, one message is one row. |

## The mapping: `[csv.mapping]` or `[json.mapping]`

One line per Parquet column, in the order of the columns:

```
name = { source = ..., type = "..." }
```

At least one column is required.

| Source | Format | Value |
|---|---|---|
| `0`, `1`, … | CSV | The CSV value at that position, counting from 0. |
| `"/device/id"` | JSON | A JSON Pointer into the whole message. |
| `"@/temp"`, `"@"` | JSON with `explode` | A JSON Pointer into the exploded element, or the element itself. |
| `"$topic"` | both | The MQTT topic of the message. |
| `"$source"`, `"$broker"`, `"$client_id"`, `"$filters"` | both | Values stored once per segment: `mqtt`, `host:port`, the client ID, and the topic filters joined by commas. |
| `"$received_ts"` | both | When Ingest received the message, in milliseconds since 1970 (UTC). |
| `"$payload"` | both | The whole message as text. |

The types are `"string"`, `"i64"`, `"f64"`, `"bool"`, and `"timestamp_ms"` (milliseconds since 1970, UTC).

- Every column is nullable. An empty value, a missing JSON key, and a JSON null become null.
- A JSON object or array in a `string` column is stored as JSON text.
- A value that does not fit its type becomes null and is reported once per column and segment.
- If more than half of a column fails, the segment is neither converted nor deleted, because the mapping is probably wrong.

## Examples

CSV, with the optional settings shown commented out:

```toml
[wal]
dir = "/var/lib/stream-to-parquet/wal"
max_batch = 100

[mqtt]
host = "localhost"
port = 1883
client_id = "stream-to-parquet-1"
topics = ["sensors/#"]
keep_alive_secs = 30
# username = "user"
# password = "secret"

[csv]
delimiter = ","

[csv.mapping]
received = { source = "$received_ts", type = "timestamp_ms" }
topic = { source = "$topic", type = "string" }
temperature = { source = 0, type = "f64" }

[parquet]
dir = "/var/lib/stream-to-parquet/parquet"
# compression = "zstd"
```

JSON, with one row per element of `readings`:

```toml
[wal]
dir = "/var/lib/stream-to-parquet/wal"
max_batch = 100

[mqtt]
host = "localhost"
port = 1883
client_id = "stream-to-parquet-2"
topics = ["devices/+/readings"]
keep_alive_secs = 30

[json]
explode = "/readings"

[json.mapping]
received = { source = "$received_ts", type = "timestamp_ms" }
device = { source = "/device/id", type = "string" }
temperature = { source = "@/temp", type = "f64" }

[parquet]
dir = "/var/lib/stream-to-parquet/parquet"
compression = "snappy"
```
