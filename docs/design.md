# Design: stream-to-parquet

## Purpose

The software reads metric-like messages from a stream source that does not keep them, such as an MQTT broker, and writes them to Parquet files reliably and efficiently, so that they can be persisted in long-term storage and support downstream analysis with standard tools.

## Requirements

### Functional

- No message may be lost. The delivery principle is "at least once": a message that was acknowledged to the source is never lost, and duplicates are acceptable.
- The software must tolerate being killed at any time and recover automatically.
- Several stream sources must be supported, at least MQTT.
- Several payload formats must be supported, at least CSV and JSON.
- The user chooses which fields of a message become columns, with their names and types.
- One message may become one row (wide) or several rows (long), for example when an array is exploded.
- The output must be readable by standard Parquet tools.
- Data that cannot be processed is neither fixed nor retried. Messages and values that cannot be processed are recorded as empty. Errors are reported as a summary and do not stop the processing unless they exceed a limit.
- Multiple instances of the software can be run in parallel.

### Non-functional

- The software should be fast, and its resource use efficient and predictable.
- The configuration, including performance tuning options, should be kept to a necessary minimum.

### Out of scope

- The streamed data is assumed to follow a single schema. Schema drift is not handled.
- Exactly-once delivery, and operation across several hosts or in a cluster.
- Multiple data streams. A single instance connects one source to one output, and more streams are handled by running more instances.
- Automatic scaling. The software is conceptually single-threaded and uses threads only to avoid waiting. More throughput comes from running more instances.
- Sources that keep messages in their own durable log, such as Kafka, Pulsar, or NATS JetStream. They can be read directly into Parquet, which is a different program ([ADR 2](adr.md#adr-2-only-sources-without-their-own-log)).

## Key challenges

- The data source can only buffer a limited number of messages, so messages must be processed and acknowledged in batches.
- A Parquet file cannot be appended to and is unreadable until it is completely written.
- Durability is expensive: each commit to disk is slow, so batches should be as large as the source allows.
- The stream never ends and its rate can vary. Resource consumption must not grow with it, but stay within predictable limits.

## Design goals

1. Make a crash harmless. `kill -9`, an OOM kill, SIGTERM, and power loss are covered by the same safety principles.
1. Leave control to standard system services. The init system starts, restarts, and limits the processes, and the software has no control logic of its own.
1. Avoid configuration options whose value is virtually indisputable, and whatever the code can reasonably derive, it derives.
1. Stop loudly on failure and leave the data where it is. Nothing is deleted before its replacement is safely on disk.
1. Keep distribution simple. A deployment needs nothing beyond what the host already has: no runtime, no database, and no other services.

## Architecture

### Core idea

Messages are made durable first, in a simple append-only log (write-ahead log, WAL), and only then acknowledged. The WAL is written as a series of files (_segments_), rotated regularly. Rotation _seals_ the currently open file and starts a new _open_ file. On a crash, the open file is repaired and sealed on the next start. Sealed files are picked up by a separate process and converted to one Parquet file in a single pass. The sealed file is only deleted once the Parquet file has been written.

### Processes

Two processes work together and share only files ([ADR 4](adr.md#adr-4-separate-ingest-and-convert-processes)). _Ingest_ reads the stream and appends every message to the WAL. _Convert_ turns sealed WAL segments into Parquet files and then deletes them.

![Processes](processes.excalidraw.svg)

Each pair of these processes handles a single data stream. Ingest runs continuously, while Convert can be run on demand or scheduled on a timer. They run isolated: a crash or stalled execution of one doesn't interfere with the other.

#### Ingest

The ingestion loop is independent of the source's protocol:

1. Receive messages and append them to the open WAL segment. They are not confirmed durable yet.
2. When the limit of pending messages is reached _or_ the stream pauses, the current batch is committed with a single fsync.
3. After a successful commit, the batch is acknowledged to the source. Only now may the source forget the messages.
4. Rotate the segment when the configured period ends, e.g. at the UTC day change.

In most setups the commit (the fsync) limits throughput, so a batch should be as large as the number of unacknowledged messages the source allows. Ingest does not need to know that number: when it is reached, the source stops sending, and the pause ends the batch. A fixed upper limit only protects against sources that never pause.

On every start ([ADR 7](adr.md#adr-7-crash-only-every-start-is-a-recovery)), before anything is received, Ingest repairs a segment that is still open. It reads the records in order, checks each CRC, cuts the file off after the last valid record, and seals it. Only records after the last commit can be torn, and those were never acknowledged, so the source delivers them again.

A failed fsync is fatal. The process exits with code 74 and retries nothing, because the state of the file can no longer be trusted ([ADR 8](adr.md#adr-8-a-failed-fsync-is-fatal)). The next start recovers as above.

#### Convert

Convert takes the sealed segments in the order of their sequence numbers, turns each into one Parquet file, and exits. It never reads the open segment, so the two processes need no lock.

Each segment is replaced in steps:

1. Read the segment and write it as row groups to a temporary Parquet file.
2. Commit the file (fsync the file, rename to its final name and fsync the directory).
3. Delete the segment file to free disk space and fsync the WAL directory.

Once deleted, a segment cannot be converted again: the WAL is a buffer, not an archive. Whoever needs the raw messages can map `$payload` into a string column.

Every step is safe to interrupt, and nothing is deleted before its replacement is on disk (design goal 4). After a crash, a rerun first removes leftover temporary files. It recognizes its own earlier output by the segment name and size stored in the file's metadata, and it never overwrites a file that came from another segment.

If a segment cannot be converted, because the mapping is wrong or the segment is damaged, Convert stops with an error. That segment and all later ones stay in place, so after the config is fixed, a rerun continues where it stopped. A damaged segment needs an operator.

#### Failure scenarios

| Event | Result |
|---|---|
| Ingest crashes or is killed | Acknowledged messages are on disk, and unacknowledged ones are delivered again, so duplicates are possible. The next start seals the open segment. |
| Power loss | The same, because acknowledgement follows the fsync. A torn last record is cut off during recovery. |
| fsync fails | Ingest exits with code 74. The batch was not acknowledged, so the broker delivers it again. |
| The broker is down | Ingest reconnects. The broker queues messages for the session meanwhile. |
| Convert crashes | The segment is untouched, or its output is complete. A rerun continues. |
| The mapping is wrong | The segment stays, no file is written, and Convert fails with the first bad value as an example. |
| A segment is damaged | Convert stops with an error and leaves the segment for an operator. |

### Components

#### Write-ahead Log

The WAL is the touch point and contract between Ingest and Convert. It is necessary because Parquet files cannot be appended to, and the source limits the number of unacknowledged messages ([ADR 1](adr.md#adr-1-write-ahead-log-before-parquet)). It is a custom implementation ([ADR 3](adr.md#adr-3-custom-wal-with-daily-rotation)). Segments are currently rotated once per UTC day. An open segment is named `.wal.open` and a sealed one `.wal`. The rename is the handover to the converter, so no lock is needed.

A segment's file name holds a sequence number, which orders the segments, and a date string, which is informational only. A counter file, `next-seq`, is written before each new segment, so a number is never used twice. The names of existing segments serve as a fallback.

Each segment starts with a header that holds its static values and field names ([ADR 3](adr.md#adr-3-custom-wal-with-daily-rotation)), followed by the records:

| Part | Content | Purpose |
|---|---|---|
| Header | File signature (magic number) `S2PW` and format version | Identifies the file and its format |
| | Static values (key and value) | Constant for the whole segment, such as the broker and topic filters |
| | Field names | Names of the per-record values, such as the topic |
| | CRC | Detects a damaged header |
| Record | Length | Lets a reader skip to the next record |
| | CRC over length and body | Detects a torn or damaged record |
| | Receive timestamp (ms) | When Ingest received the message |
| | Field values | In the order the header declares them |
| | Payload | The raw message, unchanged |

The CRC lets recovery find a torn tail. Integers are little-endian and text is UTF-8. The byte layout is documented in the module doc of `wal.rs`.

The payload is not compressed, because compressing each short message on its own gains little ([ADR 10](adr.md#adr-10-no-compression-in-the-wal)). Until a segment is converted, the WAL therefore takes about as much disk space as the raw messages.

#### MQTT reader

The MQTT reader uses QoS 1, a persistent session under a fixed `client_id`, and manual acknowledgement. The broker delivers again everything that was not acknowledged. Pending messages are queued until picked up by the same client.

The reader uses twi threads: One thread owns the network connection and forwards events. A second thread appends to the WAL, commits, and acknowledges. The split exists because the MQTT library must be driven constantly (reading, keep-alive, reconnecting, sending acknowledgements) through a blocking call that cannot be interrupted safely, while the second thread needs its own timers for commits and rotation. It is not a speed-up: messages arrive during an fsync only if the broker's in-flight window is larger than the batch.

The broker's in-flight window is the source's limit of unacknowledged messages. Once that many are pending, the broker stops sending, and the pause ends the batch. The window is a broker setting (Mosquitto: `max_inflight_messages`, 20 by default).

#### Converter

The converter turns CSV or JSON messages into rows of a Parquet file. The rows are written in row groups, and the converter reads a segment record by record into memory until a row group is complete, keeping the memory consumption predictable.

The schema comes from the config and is _not_ dynamically resolved, because a column must have the same type in every file ([ADR 9](adr.md#adr-9-schema-and-mapping-from-the-config)). Each column has a name, a source, and a type: `string`, `i64`, `f64`, `bool`, or `timestamp_ms`. The source is a CSV column number, a JSON Pointer, or a metadata field such as `$topic` or `$received_ts`. A JSON array can be exploded into one row per element.

All columns are nullable. An empty value is null. A value that does not fit its type is also null, and it is reported once per column and segment. If more than half of a column fails, the conversion fails, because the mapping is almost certainly wrong.

The static values of the segment header go into the key-value metadata of the Parquet file, together with the name and size of the segment the file came from.

#### Configuration

A single TOML file configures one data stream: Ingest, the WAL, and Convert.

- Settings are grouped into `[wal]` for the wal used by both processes, `[mqtt]` for Ingest, and `[parquet]` with either `[csv]` or `[json]` for Convert.
- Settings that describe the deployment have no default and are required.
- A setting may be left out where its absence has an obvious meaning, or where it has a sensible, that is universally applicable, default.

[configuration.md](configuration.md) lists every setting with its meaning and default.

### Known limits

- Instances must not share a `client_id`, a WAL directory, or a Parquet directory. Several instances on the same topic each receive every message, so they add redundancy, not throughput. Splitting a topic across instances would need MQTT 5 shared subscriptions.
- A segment is sealed only at the UTC day change or on restart, so the Parquet files lag behind the stream by up to a day.
- JSON can be exploded one level only, and CSV values cannot be quoted.

## Deployment

The software is a single binary written in Rust ([ADR 5](adr.md#adr-5-rust-one-binary)). Ingest and Convert are its subcommands, `ingest` and `convert`, and both read the same config file.

- Everything runs on one host, a server or a small device. The broker may run on the same host or elsewhere.
- Each data stream has one config file, one WAL directory, and one Parquet directory. The WAL directory must be on a local file system, because durability relies on fsync and an atomic rename. Downstream tools or a copy job pick up files from the Parquet directory.
- Ingest is meant to run as a systemd service that restarts it after a failure, and Convert from a systemd timer ([ADR 6](adr.md#adr-6-one-instance-per-data-stream), [ADR 8](adr.md#adr-8-a-failed-fsync-is-fatal)).
