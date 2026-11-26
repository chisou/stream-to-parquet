# Architecture decision records

Each record states a decision, why it was made, and what follows from it. Records are not edited after the fact once accepted: a changed decision gets a new record that supersedes the old one. Proposed records may still change.

Status values: **Accepted** (decided), **Proposed** (discussed, not decided), **Superseded**.

Implementation details (MQTT session settings, the topic check, the thread that drives the MQTT connection) are documented in the code comments, not here.

| # | Decision | Status |
|---|---|---|
| 1 | [Write-ahead log before Parquet](#adr-1-write-ahead-log-before-parquet) | Accepted |
| 2 | [Separate ingest and convert processes](#adr-2-separate-ingest-and-convert-processes) | Accepted |
| 3 | [One instance per config file](#adr-3-one-instance-per-config-file) | Accepted |
| 4 | [WAL format with daily segments](#adr-4-wal-format-with-daily-segments) | Proposed |
| 5 | [Segment header with statics and declared fields](#adr-5-segment-header-with-statics-and-declared-fields) | Proposed |
| 6 | [Ack only after fsync, with group commit](#adr-6-ack-only-after-fsync-with-group-commit) | Proposed |
| 7 | [A failed fsync is fatal](#adr-7-a-failed-fsync-is-fatal) | Proposed |
| 8 | [How a failed fsync terminates the process](#adr-8-how-a-failed-fsync-terminates-the-process) | Proposed |
| 9 | [Optional ack-before-fsync mode](#adr-9-optional-ack-before-fsync-mode) | Proposed |
| 10 | [Converter configuration](#adr-10-converter-configuration) | Proposed |

---

## ADR 1: Write-ahead log before Parquet

**Status:** Accepted, 2026-11-16

**Context.** Messages arrive from a stream and must end up as rows in Parquet. A Parquet file cannot be appended to: its metadata footer is written when the file is closed. Sources limit how many messages can be unacknowledged at a time, so writing Parquet directly would mean closing a file every few dozen messages, producing tiny files whose footers dominate. Such tiny Parquet files _could_ be compacted by a secondary process but the many files would need to
be persisted first.

**Decision.** Ingest appends every message to a write-ahead log (WAL) and acknowledges it from there. A converter turns each sealed WAL file into one Parquet file.

**Consequences.**
- Acks are decoupled from Parquet file size.
- The WAL needs disk space for a full file plus backlog if the converter falls behind.
- Considered and rejected: SQLite as a buffer (write amplification, VACUUM, no natural "one segment = one file" unit).

## ADR 2: Separate ingest and convert processes

**Status:** Accepted, 2026-11-16

**Context.** Reading from the data stream and conversion to Parquet are separate processes with separate concerns that can run completely independent, i.e. it would be possible to collect the data on one machine and convert on another. The converter will also need substantionally more memory, a converter running out of memory must not stop ingest.

**Decision.** One binary with subcommands, run as two systemd units: `ingest` (reading to WAL, always on) and later `convert` (oneshot, triggered by a timer or a path unit). The handoff between them is the rename of a segment from `.wal.open` to `.wal`.

**Consequences.**
- The converter can be limited with `MemoryMax=`, `Nice=`, and `IOSchedulingClass=` without affecting ingest.
- A converter crash cannot lose or block incoming messages.
- No locking is needed for the handoff, because the rename is atomic.

## ADR 3: One instance per config file

**Status:** Accepted, 2026-11-16

**Context.** Deployments may need several sources or several output streams. A configurable multi-source, multi-target service would bring the configuration complexity this project wants to avoid.

**Decision.** One process handles one source and one WAL. Several streams mean several instances, each with its own TOML config, run through a systemd template unit (`stream-to-parquet@<name>.service`, config at `/etc/stream-to-parquet/<name>.toml`).

**Consequences.**
- No code is needed for multiple sources or targets.
- Each instance needs its own `wal.dir` and its own MQTT `client_id`.
- Each instance has its own broker connection and memory footprint.
- Splitting one stream into several outputs means two instances subscribing to the same topics, so the data is stored twice.

## ADR 4: WAL format with daily segments

**Status:** Proposed, 2026-11-16. Implemented as format version 2, to be revisited once the converter exists.

**Context.** The WAL must survive crashes and power loss on small devices with flash storage, and the converter must be able to tell valid data from a damaged tail.

**Proposal.**
- Append-only segment files. Records are length-prefixed and protected by a CRC-32 that covers the length field and the body.
- Segments are named `seg-<seq>-<day>.wal(.open)`. The sequence number orders segments, and the clock never does. The next number is kept in the `next-seq` file in the WAL directory, with the existing segment names as a fallback.
- A segment is sealed when the UTC day changes: fsync, rename `.wal.open` to `.wal`, fsync the directory.
- On startup, recovery truncates a leftover `.open` segment after its last valid record and seals it.
- The WAL stores the raw payload. Decoding happens in the converter.

**Consequences.**
- About 300 lines of code instead of a dependency, with a format we fully control.
- A reader stops at the first damaged record and cannot resynchronize after it. This is acceptable because only the unacknowledged tail can be damaged by a crash.
- Rotation uses the wall clock. Devices without a real-time clock need a monotonic age check later; only `rotate_if_needed` changes.
- A bug in the payload decoding can be fixed and the WAL re-converted, because the raw payload is kept.

## ADR 5: Segment header with statics and declared fields

**Status:** Proposed, 2026-11-16. Implemented as format version 2, to be revisited once the converter exists.

**Context.** Sources carry different context: an MQTT topic, Kafka partition and offset, a CAN frame ID, or nothing. Values that are constant for a whole instance would waste bytes in every record. With 10 million small telemetry messages per day, per-record overhead matters.

**Proposal.** Each segment starts with a header holding:
- **Statics:** key/value pairs constant for the whole segment (`source`, `broker`, `client_id`, `filters`, possibly `topic`).
- **Fields:** the names of the values every record carries, in order.

Records carry only the values, by position. The converter resolves a name such as `$topic` from the record's fields first, then from the statics. All keys and values are UTF-8 text, and the converter types them through its column config. The WAL and the converter do not know the source type.

**Consequences.**
- A new source needs code only in ingest.
- A name is either a static or a field, never both. Every record carries every declared field.
- A segment never spans a restart, so a config change always starts a new segment with a new header.
- For MQTT, a single filter without wildcards makes the topic a static: 72 bytes per record for the example telemetry line, instead of 103 with the topic in every record.
- Considered and rejected: a source-type byte with one fixed record layout per source, which would require converter changes for every new source.

## ADR 6: Ack only after fsync, with group commit

**Status:** Proposed, 2026-11-16. Implemented.

**Context.** An ack tells the broker it may forget the message. Acking before the data is on disk loses messages on power loss. One fsync per message is far too slow (about 4 ms each on a Mac SSD, possibly 10 to 50 ms on an SD card).

**Proposal.**
- A message is acked only after the fsync that covers it has succeeded.
- Group commit: messages are collected while they arrive back to back and committed as soon as the stream pauses (no message within 1 ms) or the batch reaches `max_batch`. Then all of them are acked, in arrival order.
- No time-based commit interval. A steady stream adds at least one message per millisecond, so a batch waits at most about `max_batch` ms. If the broker's in-flight window is smaller than `max_batch`, the broker stops after its window and the pause triggers the commit.

**Consequences.**
- Delivery is at-least-once. Records appended since the last successful fsync were never acked; if they are lost, the source redelivers them.
- Throughput is roughly the broker's in-flight window divided by (fsync time plus round trip). Measured on a Mac: 3,500 msg/s with Mosquitto's default window of 20, and 26,000 msg/s with a window of 1,000 and `max_batch = 100`.
- Waiting for a full batch was rejected: with a window of 20 and a batch of 100, the loop sat idle until the interval expired, which capped throughput at about 40 msg/s.

## ADR 7: A failed fsync is fatal

**Status:** Proposed, 2026-11-16. Implemented.

**Context.** fsync can fail, for example because of a disk error.

**Proposal.** On a failed fsync, the process exits without acking and without retrying. systemd (`Restart=always`) starts a new process, whose recovery seals the uncertain segment and continues in a new one.

**Reasons.**
- **No retry:** on Linux, a failed fsync can mark the unwritten pages as clean, so a second fsync reports success although the data never reached disk. PostgreSQL made this widely known in 2018 ("fsyncgate").
- **No special handling of the rows written since the last fsync:** they were never acked. Either they reached disk anyway (redelivered, so they appear twice) or they were lost (redelivered, so they appear once). Both are correct under at-least-once.
- **Restart instead of in-process recovery:**
  - An MQTT 3.1.1 broker redelivers unacked messages only when the session resumes on a new connection. In-process recovery would have to drop the connection anyway, plus discard pending acks, buffers, and the open file. A restart does all of that by construction.
  - Startup recovery runs after every crash, so it is exercised and tested. A separate in-process path would run only on rare disk errors.
  - A broken disk fails visibly: repeated restarts until systemd's start limit marks the unit as failed.

**Consequences.**
- If the machine did not reboot, recovery may read pages from the cache that never reached disk. This is harmless, because those records were never acked: they are redelivered into the new segment, and at worst appear twice. If the cached pages are evicted later, the sealed segment can end earlier when the converter reads it, which also affects only unacked records.
- The comment on `Wal::commit` states the no-retry rule so it is not undone later.
- How the process actually terminates is ADR 8.

## ADR 8: How a failed fsync terminates the process

**Status:** Proposed, 2026-11-16. Implemented except the systemd settings: `wal::FsyncFailed` covers every fsync, and `main` maps it to exit code 74.

**Context.** ADR 7 decides that a failed fsync ends the process. This record decides how: which code path, which exit code, and what systemd does next. Every fsync counts, not only the one in `Wal::commit`: sealing a segment, creating a segment (header and directory), and recovery at startup all fsync too.

**Proposal.**
- **Propagate, do not panic or abort.** The fsync error is returned with `?` from `Wal` through `mqtt::run` to `main`, which logs it and exits. No code between the fsync and `main` may catch the error and continue.
- **A dedicated exit code.** The WAL wraps every fsync error in a distinct error type (`wal::FsyncFailed`). `main` maps it to exit code 74 (`EX_IOERR` from `sysexits.h`) and logs that data since the last commit was not acknowledged. Other errors keep exit code 1. Monitoring and `journalctl` can then tell a disk problem from a config or network problem.
- **What happens during the exit:**
  - Pending messages are never acked: the ack loop runs only after a successful commit, and returning skips it.
  - Dropping the `Wal` drops its `BufWriter`, which writes its remaining buffer to the OS without fsync. This is harmless, because those records were never acked.
  - The MQTT connection thread ends with the process. The socket closes without a DISCONNECT packet, so the broker treats it as a lost connection, keeps the session, and redelivers unacked messages on reconnect. Acks still queued inside rumqttc for an earlier, successful commit may be lost; those messages come back as duplicates.
- **systemd unit settings:**
  - `Restart=on-failure`: restart after any non-zero exit code.
  - `RestartSec=5`: give a transient problem time to clear and avoid a tight loop.
  - `StartLimitIntervalSec=300` and `StartLimitBurst=5`: after 5 failed starts within 5 minutes, systemd stops restarting and marks the unit as failed. The interval must be longer than `RestartSec × StartLimitBurst`. With systemd's default interval of 10 s and `RestartSec=5`, the limit is never reached and a broken disk would restart forever.

**Alternatives considered.**
- **`panic!`**: unwinds like a normal return but exits with code 101 and prints a backtrace intended for bugs. A disk error is an expected operational failure, not a bug.
- **`std::process::abort()`**: stops immediately, without running destructors, and raises SIGABRT, which may write a core dump. Stopping without the `BufWriter` flush buys nothing, because that flush is harmless, and core dumps on small devices waste storage.
- **Exit code 1 for everything** (the current behavior): works, but a disk failure looks the same as a typo in the config.

**Consequences.**
- One exit path for every fatal error, the same one used today.
- A failing disk becomes a failed systemd unit within about half a minute, visible in `systemctl --failed` and to any monitoring that watches unit state.
- The unit file must ship with these settings. It does not exist yet (see `dev-ideas.md`).

## ADR 9: Optional ack-before-fsync mode

**Status:** Proposed, 2026-11-16. Not implemented.

**Context.** fsync latency bounds throughput and causes flash wear. Some deployments may accept a bounded loss on power failure.

**Proposal.** `durability = "os"` acks once records are handed to the OS (our `BufWriter` flushed) and fsyncs every `fsync_interval_ms`. The default stays `"fsync"`.

**Consequences.**
- A process crash loses nothing: the data is in the kernel's page cache and still reaches disk.
- A power loss or kernel crash loses the acked records since the last fsync, and the broker does not redeliver them. The loss is bounded by the fsync interval.
- A failed fsync is handled as in ADR 7 and ADR 8, but acked records may already be lost. The log must say so clearly.
- **fsync in a separate thread:**
  - The main loop could fsync on its 50 ms tick, but fsync blocks for its whole duration. No acks go out meanwhile, the broker's window fills, and the stream pauses. In this mode nothing waits for fsync, so that pause is pure loss.
  - The thread is simple, because acks do not depend on it: it calls `sync_data` on a cloned file handle every interval. It needs no watermark and no ack coordination. Rotation stays simple because sealing does its own fsync. The only coordination is reporting a failure to the main thread, which then stops.
  - Considered and rejected: no fsync at all, relying on the kernel's writeback (Linux default about 30 s). The interval cannot be set per file, and write errors are never reported to us.
- A pipelined group commit for the default mode (acks wait for a background fsync) is a separate, harder idea in `dev-ideas.md`.

## ADR 10: Converter configuration

**Status:** Proposed, 2026-11-16. CSV and JSON mapping implemented, including explode.

**Context.** Payloads are JSON or CSV and need to be flattened into columns. The configuration must stay small.

**Proposal.**
- A closed list of columns in `[csv.mapping]`, one line per column: `name = { source = ..., type = "..." }`. The order of the file is the order of the Parquet columns. The mapping sits inside the payload format's table (`[csv]` with the delimiter and `[csv.mapping]`), because sources differ per format. The table that is present selects the payload format, like `[mqtt]` selects the transport. Output settings (`dir`, later compression) stay in `[parquet]`.
- Sources: a number (the CSV value at that position), a JSON Pointer (`"/sensor/temp"`, in `[json.mapping]`), `"@/temp"` relative to the exploded element, or a `$name` resolved from the segment (ADR 5): a record field, then a header static, then the built-ins `$received_ts` and `$payload`. The names are resolved once per segment, before any record is read.
- A closed set of types: `string`, `i64`, `f64`, `bool`, `timestamp_ms`. No expressions or transforms. Timestamps accept epoch milliseconds or ISO 8601 (no zone means UTC).
- All columns are nullable. An empty value is null. A value that does not fit its type is null and is reported once per column and segment. If more than half of a column fails in a segment, the segment is not converted and not deleted, because a wrong type in the config would otherwise destroy the original text.
- JSON: `[json]` with `[json.mapping]` replaces `[csv]`; exactly one of the two is set. One message is one row. With the optional `explode = "/readings"` (a JSON Pointer to an array) every element becomes a row: `"@/temp"` sources read from the element (`"@"` is the element itself), all other sources from the whole message. An empty array gives no rows. If the path does not lead to an array, the message gives one row in which the `@` columns are bad. One explode level only. `explode` is a converter option, not a separate exporter.
- JSON values: a missing key and `null` are null, without a report. Strings, numbers and bools are read through their text, so `3` fits an `i64` column and `3.5` does not. An object or array fits only a string column, as JSON text. A payload that is not JSON makes every JSON column bad in that row.

**Open points:** nested explode, CSV quoting and messages with several lines, a dead-letter path for damaged segments.

