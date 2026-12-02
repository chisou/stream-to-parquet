# Architecture decision records

Each record states a decision, why it was made, and what follows from it. Records are not edited after the fact once accepted: a changed decision gets a new record that supersedes the old one. Proposed records may still change.

Status values: **Accepted** (decided), **Proposed** (discussed, not decided), **Superseded**.

Implementation details (MQTT session settings, the topic check, the thread that drives the MQTT connection) are documented in the code comments, not here.

| # | Decision | Status |
|---|---|---|
| 1 | [Write-ahead log before Parquet](#adr-1-write-ahead-log-before-parquet) | Accepted |
| 2 | [Only sources without their own log](#adr-2-only-sources-without-their-own-log) | Accepted |
| 3 | [Custom WAL with daily rotation](#adr-3-custom-wal-with-daily-rotation) | Accepted |
| 4 | [Separate Ingest and Convert processes](#adr-4-separate-ingest-and-convert-processes) | Accepted |
| 5 | [Rust, one binary](#adr-5-rust-one-binary) | Accepted |
| 6 | [One instance per data stream](#adr-6-one-instance-per-data-stream) | Accepted |
| 7 | [Crash-only: every start is a recovery](#adr-7-crash-only-every-start-is-a-recovery) | Accepted |
| 8 | [A failed fsync is fatal](#adr-8-a-failed-fsync-is-fatal) | Accepted |
| 9 | [Schema and mapping from the config](#adr-9-schema-and-mapping-from-the-config) | Accepted |
| 10 | [No compression in the WAL](#adr-10-no-compression-in-the-wal) | Proposed |

---

## ADR 1: Write-ahead log before Parquet

**Status:** Accepted, 2026-11-16.

**Context.** Messages arrive from a stream and must end up as rows in Parquet. A Parquet file cannot be appended to: its metadata footer is written when the file is closed. Sources limit how many messages can be unacknowledged at a time, so writing Parquet directly would mean closing a file every few dozen messages, producing tiny files whose footers dominate.

**Decision.** Ingest appends every message to a write-ahead log (WAL) and acknowledges it from there. Convert turns each sealed WAL segment into one Parquet file.

**Alternatives.**
- Tiny Parquet files, compacted later by a second process. The many small files would have to be persisted first, and compaction is a second write of all data.
- SQLite as a buffer. Write amplification, VACUUM, and no natural "one segment = one file" unit.

**Consequences.**
- Acks are decoupled from Parquet file size.
- The WAL needs disk space for a full segment plus the backlog if Convert falls behind.

## ADR 2: Only sources without their own log

**Status:** Accepted, 2026-11-16.

**Context.** The WAL exists because the source limits how many messages may stay unacknowledged (ADR 1). Some sources keep messages durably themselves: Kafka, Pulsar, NATS JetStream, AWS Kinesis, and Redis Streams store them in a log for a configured retention time, for any number of unread messages, and a consumer confirms its position with an offset. For these sources, the WAL would duplicate what the source already does.

**Decision.** The software supports only sources without their own durable log, such as MQTT, and later possibly AMQP or HTTP push. Sources with a log are out of scope.

**Reasons.**
- With a log-based source, the direct path is simpler: read until there is enough for one Parquet file, write it, then commit the offsets. After a crash, the source delivers again from the last committed offset. With deterministic file names this even gives exactly-once.
- That path shares nothing of this architecture: no WAL, no two processes, no handover by rename. Instead it needs offset management, one file per partition, and handling of partition rebalancing. It would be a different program.
- A WAL in front of a log-based source costs double writes, double disk space, and more flash wear, for no gain in durability.
- Log-based sources to Parquet are already well served, for example by Kafka Connect sinks, Redpanda Connect, and Vector.

**Alternatives.**
- Log-based sources through the WAL, like MQTT. One architecture for every source, but with the costs above.
- Both paths in this software: the WAL for sources without a log, and a direct path for sources with one. Two runtime shapes, with different failure behavior, tests, and operations.

**Consequences.**
- The mapping and the Parquet writer do not depend on the WAL. If a separate tool for log-based sources is ever built, they can move into a shared library.

## ADR 3: Custom WAL with daily rotation

**Status:** Accepted, 2026-11-16. Implemented as format version 2.

**Context.** The WAL must survive crashes and power loss on small devices with flash storage, and Convert must be able to tell valid data from a damaged tail.

**Decision.**
- Append-only segment files. Records are length-prefixed and protected by a CRC-32 that covers the length field and the body.
- Segments are named with a sequence number and a date, `.wal.open` while open and `.wal` when sealed. The sequence number orders segments, and the clock never does. The date is informational only.
- A segment is sealed when the UTC day changes: fsync, rename `.wal.open` to `.wal`, fsync the directory. After a crash, recovery seals it (ADR 7).
- The WAL stores the raw payload. Decoding happens in Convert.
- Each segment starts with a header with the static values of the segment (such as `broker` and `filters`) and the names of the per-record fields (such as `topic`). Records carry only the values. The WAL and Convert do not know the source type, so a new source needs code only in Ingest.

**Reasons.**
- The format needs only what this software uses: append, commit, cut off a torn tail, seal, read in order. That is little code, and every byte of it is ours to test and document.
- Decoding is where bad data has to be handled. Ingest never looks at the payload, so a malformed message cannot make it fail, and errors are handled in Convert, where nothing is lost yet.
- Daily rotation is the simplest rule and a common convention: one file per day is easy to find and to reason about. It needs no setting.

**Alternatives.**
- An existing log or embedded database library. More features than needed, a format we do not control, and its own recovery behavior to understand and trust.
- Rotation by size or age. Hands data over sooner, but needs a setting and makes the file boundaries arbitrary.

**Consequences.**
- A few hundred lines of code instead of a dependency. Format changes are ours to make, and ours to keep compatible.
- Rotation uses the wall clock. Devices without a real-time clock need a monotonic age check later, which changes only the rotation check.
- Parquet files lag behind the stream by up to a day. A size limit or a "seal now" signal would hand data over sooner (see `dev-ideas.md`).
- Because the raw payload is kept until conversion, a wrong mapping stops Convert before anything is lost (ADR 9), and the segment can be converted again after the config is fixed.

## ADR 4: Separate Ingest and Convert processes

**Status:** Accepted, 2026-11-16.

**Context.** Reading from the data stream and converting to Parquet are separate concerns that can run completely independently. It would even be possible to collect the data on one machine and convert it on another. Convert needs substantially more memory, and running out of memory in Convert must not stop Ingest.

**Decision.** Ingest and Convert are separate processes, run as two systemd units: Ingest always on, Convert as a oneshot triggered by a timer. They share only files, and the handover between them is the rename of a segment from `.wal.open` to `.wal`.

**Alternatives.**
- One process with a converter thread. Simpler to start, but a converter running out of memory or crashing takes Ingest down with it, and the two cannot be limited separately.

**Consequences.**
- Convert can be limited with `MemoryMax=`, `Nice=`, and `IOSchedulingClass=` without affecting Ingest.
- A crash of Convert cannot lose or block incoming messages.
- No locking is needed for the handover, because the WAL segment file rename is atomic.

## ADR 5: Rust, one binary

**Status:** Accepted, 2026-11-27. Implemented.

**Context.** The software must be fast, run as a service with nothing else to operate, and be easy to install on servers and small devices.

**Decision.**
- Rust. It compiles to one self-contained native binary with no runtime to install, is fast, and is memory-safe without a garbage collector.
- One binary, `stream-to-parquet`, with the subcommands `ingest` and `convert` for the two processes, plus tools for inspection such as `dump`. All supported sources and payload formats are always built in.

**Alternatives.**
- Each source as a build option (a cargo feature), with lean and full builds. The supported sources have small client libraries, so build options would only add a CI matrix and packages that replace each other. Can be reconsidered if a source with a heavy dependency is added.
- One binary per process or per source. The name says what it does, but a deployment installs and updates several files.

**Consequences.**
- A deployment installs one file.
- "Self-contained" still means linking the system C library (glibc) dynamically. A fully static binary needs a musl build. C code such as `zstd` is linked into the binary and adds no runtime dependency, but needs a C cross toolchain for a device target (see `dev-ideas.md`).

## ADR 6: One instance per data stream

**Status:** Accepted, 2026-11-16.

**Context.** Deployments may need several sources or several output streams.

**Decision.** One config file describes one data stream: one source, one WAL, and one Parquet directory. Several streams mean several instances, each with its own TOML config, run through a systemd template unit (`stream-to-parquet@<name>.service`, config at `/etc/stream-to-parquet/<name>.toml`).

**Alternatives.**
- One service for several sources and targets. One process to run, but the configuration would need routing between sources and outputs, which is the complexity this project wants to avoid.

**Consequences.**
- No code is needed for multiple sources or targets.
- Each instance needs its own `wal.dir`, its own `parquet.dir`, and its own MQTT `client_id`.
- Sources that balance load across subscribers, such as MQTT 5 shared subscriptions, can split one stream. Each instance then writes its own Parquet files for its share of the stream.
- Each instance has its own broker connection and memory footprint.
- Splitting one stream into several outputs means two instances subscribing to the same topics, so the data is stored twice.

## ADR 7: Crash-only: every start is a recovery

**Status:** Accepted, 2026-11-27. Implemented: neither process handles SIGTERM.

**Context.** The processes can be stopped at any moment: by `kill -9`, an OOM kill, SIGTERM from systemd, or a power loss. Only some of these allow code to run before the process ends.

**Decision.**
- There is no separate shutdown path. SIGTERM ends the process like a kill, and the next start recovers.
- Ingest, before it receives anything, truncates a leftover `.wal.open` segment after its last valid record (the CRC tells) and seals it.
- Convert removes leftover temporary files, recognizes its own earlier output, or starts the segment again.
- Correctness never depends on code that runs at shutdown. Acking only after fsync already makes a kill safe.

**Reasons.**
- Recovery runs on every start, so it is exercised and tested all the time, including by the end-to-end test with 60 kills. A shutdown path would run rarely and could hide bugs, the same reasoning as in ADR 8.
- A kill and a power loss cannot be handled by shutdown code anyway, so recovery is needed in any case. A second path would only add code.
- Only records after the last commit can be torn, and those were never acknowledged, so the source delivers them again.

**Alternatives.**
- Seal the open segment on SIGTERM (graceful shutdown). The log stays free of recovery messages, and the segment reaches Convert without waiting for the next start. Not needed for correctness.

**Consequences.**
- Every restart logs a recovery, even a planned one.
- After a planned stop, the open segment is sealed only on the next start.
- A reader stops at the first damaged record and cannot resynchronize after it. This is acceptable because only the unacknowledged tail can be damaged by a crash.
- A graceful shutdown may be added later as an optimization (see `dev-ideas.md`), but the system must stay correct when it does not run.
- A command that brings the directories of a stopped instance into a clean state (e.g. clean: seal a leftover open segment, remove temporary files), without connecting to the source, could be added for a retired instance. Until then, running ingest and convert once does the same.

## ADR 8: A failed fsync is fatal

**Status:** Accepted, 2026-11-16. Implemented except the systemd settings.

**Context.** fsync can fail, for example because of a disk error. Every fsync counts, not only the commit of a batch: sealing a segment, creating a segment, and recovery at startup all fsync too.

**Decision.**
- On a failed fsync, the process exits without acking and without retrying. systemd starts a new process, whose recovery seals the uncertain segment and continues in a new one (ADR 7).
- The exit has its own code, 74 (`EX_IOERR` from `sysexits.h`). Other errors exit with 1.
- systemd restarts after a failure, with a start limit, so a broken disk ends as a failed unit instead of restarting forever.

**Reasons.**
- **No retry:** on Linux, a failed fsync can mark the unwritten pages as clean, so a second fsync reports success although the data never reached disk. PostgreSQL made this widely known in 2018 ("fsyncgate").
- **No special handling of the records written since the last fsync:** they were never acked. Either they reached disk anyway (redelivered, so they appear twice) or they were lost (redelivered, so they appear once). Both are correct under at-least-once.
- **Restart instead of in-process recovery:**
  - An MQTT 3.1.1 broker redelivers unacked messages only when the session resumes on a new connection. In-process recovery would have to drop the connection anyway, plus discard pending acks, buffers, and the open file. A restart does all of that by construction.
  - Startup recovery runs after every crash, so it is exercised and tested. A separate in-process path would run only on rare disk errors.
- **Own exit code:** monitoring and `journalctl` can tell a disk problem from a config or network problem.

**Alternatives.**
- Retry the fsync. Unsafe, see above.
- Recover inside the running process. A second recovery path that runs only on rare disk errors.

**Consequences.**
- If the machine did not reboot, recovery may read pages from the cache that never reached disk. This is harmless, because those records were never acked: they are redelivered into the new segment, and at worst appear twice. If the cached pages are evicted later, the sealed segment can end earlier when Convert reads it, which also affects only unacked records.
- A failing disk becomes a failed systemd unit within minutes, visible in `systemctl --failed`.
- How the error travels to `main` and what happens on the way out is documented at `wal::FsyncFailed`. The systemd settings are listed with the unit file idea in `dev-ideas.md`.

## ADR 9: Schema and mapping from the config

**Status:** Accepted, 2026-11-16. CSV and JSON mapping implemented, including explode.

**Context.** Payloads are JSON or CSV and need to be flattened into columns. The schema must be the same in every Parquet file, and the configuration must stay small.

**Decision.**
- The schema comes from the config: one line per column with a name, a source, and a type. It is not inferred from the data, because a column must have the same type in every file, whatever the first messages of a segment happen to contain.
- A source is a CSV position, a JSON Pointer, or a value from the record or segment header (ADR 3).
- A closed set of types: `string`, `i64`, `f64`, `bool`, `timestamp_ms`. No expressions or transforms.
- A JSON array can be exploded into one row per element, one level deep.
- All columns are nullable. A value that does not fit its type is null and is reported once per column and segment. If more than half of a column fails in a segment, the segment is neither converted nor deleted, because the mapping is almost certainly wrong.

The syntax and the exact rules are in `configuration.md`.

**Alternatives.**
- Infer the schema from the data. No mapping to write, but types can change between files, and a column that is empty in one segment has no type at all.
- Expressions or transforms in the mapping. More power, but a small language to design, document, and test. Downstream tools do this better.

**Consequences.**
- A value that does not fit its type is lost once the segment is deleted. Only its count and a first example are reported. The 50% limit only catches a mapping that is wrong as a whole, not single bad values or a column that is partly wrong.
- Whoever cannot accept this maps `$payload` into a string column, so the raw message stays in the Parquet file.

**Open points:** nested explode, CSV quoting and messages with several lines, timestamp formats.

## ADR 10: No compression in the WAL

**Status:** Proposed, 2026-11-30. Implemented: payloads are stored as received.

**Context.** WAL segments use disk space and, on small devices, cause flash wear. Payloads are short, typically tens to a few hundred bytes per message, and are appended and fsynced in batches before they are acknowledged.

**Decision.** The WAL stores every payload unchanged, without compression. Compression happens in Convert, where Parquet compresses whole columns.

**Reasons.**
- Compressing each short message on its own gains little: a compressor needs context to find repetitions, and a single message offers almost none.
- Compressing larger blocks would gain more, but a block would have to span several records. Appending, the CRC per record, and cutting off a torn tail during recovery would all become more complex.
- Compression runs before the ack, so it would add latency to every batch.
- The WAL is short-lived: a segment is deleted once its Parquet file is written.

**Alternatives.**
- Per-record compression with a trained dictionary (zstd supports this). Good ratios even for short messages, but the dictionary has to be trained, stored, and kept with every segment.
- Compression per batch or per segment, with the drawbacks above.
- File system compression (btrfs, ZFS), which needs no code. It is a deployment choice and stays possible.

**Consequences.**
- The WAL takes about as much space as the raw messages. Measured: about 180 MB for 1 million JSON messages, which became about 26 MB of Parquet with zstd.
- The raw payload stays readable with `dump`.
