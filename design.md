# Design: stream-to-parquet

## TODO

- Decide whether the stream source and the payload format are compiled in (cargo features) or chosen in the config. Today the source is MQTT only, and the format is chosen in the config.
- Confirm what "tuning from outside" covers: the three settings listed under the functional requirements, or also broker and operating system settings in a deployment guide.
- Add measured throughput and memory use for the target hardware, as evidence for the goal "fast and memory efficient". Earlier measurements came from a laptop and do not carry over to an SD card.
- Move ADRs 4 to 10 from Proposed to Accepted once the WAL format and the converter have proven themselves, and keep this document in line with them.
- Describe graceful shutdown, disk-full handling, and Kafka once they are decided.
- Report a JSON message whose explode array is empty. Today it yields no row and no report, so it looks like a lost message.

Temp notes:
- The software stays as bare as possible, and performance tuning is possible from outside. Today that means `wal.max_batch`, the broker's in-flight window, and `parquet.compression`.

## Purpose

The software reads metric-like messages from a stream-based data source and writes them to Parquet files reliably and efficiently, so that they can be persisted in long-term storage and support downstream analysis with standard tools.

## Requirements

### Functional

- No message must be lost. The delivery principle is "at least once": a message that was acknowledged to the source is never lost, and duplicates are acceptable.
- The software must tolerate being killed at any time and recover automatically on the next start.
- Several stream sources must be supported, at least MQTT and Kafka.
- Several payload formats must be supported, at least CSV and JSON.
- The user chooses which fields of a message become columns, with their names and types.
- One message may become one row (wide) or several rows (long), for example when an array is exploded.
- The output must be readable by standard Parquet tools.
- Data that cannot be processed is neither fixed nor retried. Unprocessable messages/values are recorded as empty. Errors are reported as a summary and do not stop the processing unless they exceed a limit.
- Multiple instances of the software can be run in parallel.

### Non-functional

- The software should be fast and memory efficient.
- It runs as systemd services on one host, with nothing else to operate.
- The configuration is kept to a necessary minimum.
- Performance tuning options should be kept to a necessary minimum.

### Out of scope

- The streamed data is assumed to follow a single schema. Schema drift is not handled.
- Exactly-once delivery, and operation across several hosts or in a cluster.
- Multiple data streams; a single instance is intended for one source to one sink. Multiple data streams are realized by running multiple instances.
- Automatic scaling. The software is conceptually single-threaded and uses threads only to avoid waiting. More throughput comes from running more instances.

## Key challenges

- The data source cannot buffer all messages, so they must be read in small batches and acknowledged as such.
- A Parquet file cannot be appended to and is unreadable until it is completely written.

## Core idea

Messages are made durable first, in a simple append-only log, and only then acknowledged. A separate converter later turns the log into Parquet files. The two jobs are kept apart, so the part that must not lose data stays small, and a crash at any time is a safe way to stop.

## Design goals

- Whatever can be fixed in code is not a setting.
- Acknowledge a message only after it is fsynced to disk.
- Make a crash harmless by design. `kill -9`, an OOM kill, SIGTERM, and power loss are all safe, so there is no shutdown protocol to get wrong.
- Stop loudly on failure and leave the data where it is. Nothing is deleted before its replacement is safely on disk.

## Architecture

- Two processes work together and share only files (ADR 2). `run` reads the stream and appends every message to a write-ahead log (WAL). `convert` turns sealed WAL segments into Parquet files and then deletes them.
- The WAL exists because a Parquet file cannot be appended to, and the source limits how many messages may stay unacknowledged (ADR 1).
- Each instance has its own config file and runs as its own systemd service (ADR 3).
- `dump` is a debug command that prints the records of a segment.

## Ingest

- The MQTT source uses QoS 1, a persistent session under a fixed `client_id`, and manual acknowledgement. The broker delivers again everything that was not acknowledged.
- One thread owns the network connection and forwards events. A second thread appends to the WAL, commits, and acknowledges. This keeps messages arriving while the disk is busy, which serves the goal of being fast.
- Commits are grouped: messages are collected until the stream pauses for 1 ms or `wal.max_batch` is reached, and one fsync then covers the whole batch (ADR 6). An fsync is the slowest step, so sharing it across a batch is the main reason ingest is fast. Throughput therefore depends on the broker's in-flight window and on `wal.max_batch`.
- A failed fsync is fatal. The process exits with code 74 and retries nothing, because the state of the file can no longer be trusted (ADR 7 and 8).

## WAL

- The WAL is a set of append-only segments, one per UTC day (ADR 4). A segment is named `.wal.open` while it is written and `.wal` once it is sealed. The rename is the handover to the converter, so the two processes need no lock.
- A segment header holds the static values of the segment and the names of the per-record fields, such as the topic (ADR 5). Each record is length-prefixed and carries a CRC.
- On start, recovery cuts off a torn tail and seals the segment.
- Segment numbers are never reused. A counter file, `next-seq`, is written before each new segment, and the file names serve as a fallback.

## Convert

- The converter reads only sealed segments and writes one Parquet file per segment.
- For each segment it writes a temporary file, fsyncs it, renames it, fsyncs the directory, and deletes the segment. Each step is safe to interrupt. A rerun recognizes its own earlier output from the file's metadata and never overwrites a file from another segment.
- The schema comes from the config and not from the data, because a column must have the same type in every file (ADR 10). Each column has a name, a source, and a type: `string`, `i64`, `f64`, `bool`, or `timestamp_ms`.
- A source is a CSV column number, a JSON Pointer, or a `$name` such as `$topic` or `$received_ts`. A JSON array can be exploded into one row per element.
- All columns are nullable. An empty value is null. A value that does not fit its type is also null, and it is reported once per column and segment. If more than half of a column fails, the segment is neither converted nor deleted, because a wrong type in the config would otherwise destroy the original text.
- The converter reads a segment record by record and never loads it completely. Rows are written in row groups of 100,000, so memory use is about one row group, which serves the goal of being memory efficient. Compression is `none`, `snappy`, or `zstd` (the default).

## Configuration

- Each instance has one TOML file, and an unknown key fails when the file is loaded.
- Settings that describe the deployment have no default. A setting may be optional where leaving it out has an obvious meaning, and tuning settings have a default in code.
- The file holds one input transport (`[mqtt]`), one payload format (`[csv]` or `[json]`, each with its own mapping), and the output settings in `[parquet]`.

## Failure behavior

| Event | Result |
|---|---|
| The service crashes or is killed | Acknowledged messages are on disk, and unacknowledged ones are delivered again, so duplicates are possible. The next start seals the open segment. |
| Power loss | The same, because acknowledgement follows the fsync. A torn last record is cut off during recovery. |
| fsync fails | The service exits with code 74. The batch was not acknowledged, so the broker delivers it again. |
| The broker is down | The service reconnects. The broker queues messages for the session meanwhile. |
| The converter crashes | The segment is untouched, or its output is complete. A rerun continues. |
| The mapping is wrong | The segment stays, no file is written, and the run fails with the first bad value as an example. |
| A segment is damaged | The converter stops with an error and leaves the segment for an operator. |

## Testing

- Unit tests cover the WAL format and recovery, the converter and mapping rules, the config, and topic matching.
- An end-to-end test runs a real Mosquitto broker and the real binary. It kills the service 60 times in the middle of a stream and checks that no message is missing afterwards (`tests/ingest_durability.rs`).
- Performance is measured by hand with the `publish` example and is not asserted in tests.

## Known limits

- There is no handling for a full disk, no lock against two instances on one directory, and no special exit code for config errors.
- CSV fields cannot be quoted, JSON can be exploded one level only, and a segment is sealed only at the day change or on restart.
- Kafka, TLS, a systemd unit file, and cross-compiling for a device are not done yet.
- Redelivery, reconnect, and running `run` and `convert` at the same time are not yet covered by automated end-to-end tests.
