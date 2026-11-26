# Design: stream-to-parquet

Draft, bullets only. Decisions and their reasons are in `adr.md` (cited as ADR n), ideas for later in `dev-ideas.md`, and the points this document still has to explain in `design-notes.md`.

## Purpose

- Turn a message stream into Parquet files for analytics. MQTT today, Kafka later. Payloads are CSV or JSON.
- Runs as systemd services on one host. No database, no cluster, nothing else to operate.
- Hard requirement: a message that was acknowledged to the source is never lost. Duplicates are acceptable.

## Principles

- Durability first: a message is acknowledged to the source only after it is fsynced to disk (ADR 6).
- A crash is a valid way to stop. `kill -9`, an OOM kill, SIGTERM, and power loss are all safe, so there is no shutdown protocol to get wrong.
- Small and simple: few moving parts, a small config, and what can be fixed in code is not a setting.
- Failures stop loudly and leave the data where it is. Nothing is deleted until its replacement is safely on disk.
- Separate processes for separate jobs: the part that must not lose messages is small and does no conversion.

## Architecture

- Two processes, joined only by files (ADR 2):
  - `run` reads the stream and appends every message to a write-ahead log (WAL).
  - `convert` turns sealed WAL segments into Parquet files and deletes them.
- The WAL is why Parquet is not written directly (ADR 1): a Parquet file cannot be appended to, and the source limits how many messages may stay unacknowledged.
- One instance per config file, and one systemd service per instance (ADR 3). The config file is the only thing that tells instances apart.
- `dump` is a debug command that prints a segment.

## Ingest

- MQTT with QoS 1, a persistent session under a fixed `client_id`, and manual acknowledgement. The broker redelivers everything that was not acknowledged.
- Two threads: one owns the network connection and forwards events, the other appends to the WAL, commits, and acknowledges.
- Group commit: messages are collected until the stream pauses for 1 ms or `max_batch` is reached, then one fsync covers the batch and the batch is acknowledged (ADR 6).
- Throughput depends on the broker's in-flight window and `max_batch`. On one Mac with Mosquitto: about 167,000 msg/s with 1000, about 25,000 with 100.
- A failed fsync is fatal: the process exits with code 74 (ADR 7, 8). After a failed fsync the state of the file cannot be trusted, so nothing is retried.

## WAL

- Append-only segments, one per UTC day (ADR 4). The file is `.wal.open` while it is written and `.wal` once sealed. The rename is the handover to the converter, so the two processes need no lock.
- A header holds the segment's static values and the names of the per-record fields, such as the topic (ADR 5). Records are length-prefixed and carry a CRC.
- Recovery on start: cut off a torn tail, then seal the segment.
- Segment numbers never repeat: a counter file `next-seq` is written before each new segment, and the file names are the fallback.
- The format is still marked Proposed until the converter has proven it.

## Convert

- Reads only sealed segments and writes one Parquet file per segment.
- Per segment: write `.parquet.tmp`, fsync, rename, fsync the directory, delete the segment. Each step is safe to interrupt. A rerun recognizes its own earlier output from the file's metadata, and never overwrites a file from another segment.
- Schema comes from the config, not from the data: a list of columns, each with a source and a type (`string`, `i64`, `f64`, `bool`, `timestamp_ms`). There is no type inference, because a column must have the same type in every file (ADR 10).
- Sources: a CSV column number, a JSON Pointer, or a `$name` such as `$topic` and `$received_ts`. JSON can explode an array into one row per element.
- All columns are nullable. An empty value is null. A value that does not fit is null and is reported once per column and segment. If more than half of a column fails, the segment is not converted and not deleted, because a wrong type would otherwise destroy the original text.
- Rows are written in row groups of 100,000, so memory is about one row group. Compression is `none`, `snappy`, or `zstd` (default).
- Speed on the same Mac: about 1.9 s for 1M JSON documents, and about 0.5 s for 1M CSV rows.

## Configuration

- One TOML file per instance. A wrong key fails at load time.
- Settings that describe the deployment have no default. A setting may be optional where leaving it out has an obvious meaning. Tuning settings have a documented default in code.
- Exactly one input transport (`[mqtt]`) and one payload format (`[csv]` or `[json]`, each with its own `mapping`). Output settings are in `[parquet]`.

## Failure behavior

| Event | Result |
|---|---|
| Service killed or crashes | Acknowledged messages are on disk. Unacknowledged ones are redelivered, so duplicates are possible. The next start seals the open segment. |
| Power loss | The same, because acknowledgement follows the fsync. A torn last record is cut off at recovery. |
| fsync fails | Exit 74, nothing acknowledged for that batch, the broker redelivers it. |
| Broker down | The connection retries. The broker queues messages for the session while the service is away. |
| Converter crashes | The segment is untouched or its output is complete. A rerun continues. |
| Wrong mapping | The segment stays, nothing is written, and the run fails with the first bad example. |
| Damaged segment | The converter stops with an error and leaves it for an operator. |
| Disk full | Not handled yet (see below). |

## Testing

- Unit tests per module: WAL format and recovery, the converter and mapping rules, config, and topic matching.
- An end-to-end test with a real Mosquitto and the real binary: the service is killed 60 times mid-stream and no message may be missing afterwards (`tests/ingest_durability.rs`).
- Performance is measured by hand with the `publish` example. Results are not asserted in tests.

## Not covered yet

- Kafka as a second source, and graceful shutdown.
- Backpressure and disk-full handling, a lock file against two instances on one directory, and an exit code for config errors.
- CSV quoting, nested explode, damaged-segment handling, and sealing a segment sooner than the next day.
- TLS, a systemd unit file, and cross-compiling for a device.
- Redelivery, reconnect, and concurrent `run` with `convert` as automated end-to-end tests.
