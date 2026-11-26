# Development ideas

Ideas deferred from the first iteration. Not commitments.

## MQTT

- **Warn on retained messages.** Publishers are built for this pipeline and should never set the retain flag. A retained message is replayed by the broker on every (re)subscribe, so the same stale value would land in the WAL after each reconnect. Log a warning the first time one arrives, and store it normally.

- **Duplicates from overlapping stale subscriptions.** The topic check drops messages on topics no configured filter covers. It cannot catch a stale subscription that overlaps a current one: after changing `sensors/#` to `sensors/a` under the same `client_id`, Mosquitto delivers `sensors/a` once per matching subscription, so every message is stored twice. Possible fix: on startup, unsubscribe from the filters recorded in the newest segment header that are no longer configured. That needs the `filters` static in a parseable encoding (today it is joined with commas, which topics may contain).

- **Document broker settings.** Throughput is bounded by the broker's in-flight window per client divided by the fsync time. Mosquitto's default `max_inflight_messages 20` gives about 3,500 msg/s on a Mac and less on an SD card; 1000 gave about 26,000 msg/s. Mosquitto's default `max_queued_messages 1000` silently drops messages for our client beyond that during an outage or a slow phase. Both belong in deployment docs.

## WAL format

- **Topic dictionary.** Topics under a wildcard have low cardinality. They could be written once per segment and referenced by number. Low priority, because Parquet dictionary encoding already compresses them in the output.

## Operations

- **Lock file in `wal.dir`.** Take an `flock` in `Wal::open` so a second instance pointed at the same directory exits with a clear error instead of corrupting the WAL. The converter needs the same lock.
- **Exit code 78 (`EX_CONFIG`) for config errors.** Like 74 for a failed fsync (ADR 8), from `sysexits.h`. With `RestartPreventExitStatus=78` in the unit, systemd does not restart on a config typo, so the unit fails once with `status=78/CONFIG` instead of restarting until the start limit.
- **systemd template unit** `stream-to-parquet@.service` with the config as `/etc/stream-to-parquet/%i.toml` and `StateDirectory=stream-to-parquet/%i`.
- **Graceful shutdown.** Seal the open segment on SIGTERM. Today the next start recovers it, which works but logs a recovery.
- **Retiring an MQTT instance (admin procedure).** The persistent session makes the broker queue messages for our `client_id` while we are down. That is wanted for restarts, but when an instance is retired for good, or when its `topics` change, the old session must be discarded or the broker keeps queueing (Mosquitto drops everything beyond `max_queued_messages`, 1000 by default). Unsubscribing on shutdown is wrong, because it would lose the messages published during every restart. Procedure: stop the service, let it drain first if the queued messages matter, then connect once with the same `client_id` and a clean session. The broker discards the session, its subscriptions, and its queued messages. With the Mosquitto tools: `mosquitto_sub -h <host> -p <port> -i <client_id> -t unused/topic -W 1` (add `-u` and `-P` if needed; no `-c`, so the session is clean). Other brokers may offer an admin API or dashboard for deleting a session. A `leave <config.toml>` subcommand that does the same connection is possible, but only worth adding if this becomes a frequent task. Kafka has no session; the equivalent there is its committed offsets.
- **Monotonic rotation age.** Rotation uses the UTC day from the wall clock. On devices without an RTC, the clock can jump at NTP sync. Segment ordering already uses the sequence number, so only `rotate_if_needed` needs to change.
- **Segment counter without a state file.** The counter now lives in `wal.dir/next-seq`, written once per new segment (write, fsync, rename, fsync the directory), with the segment file names as a fallback: `Wal::open` takes the larger of the two. If both are gone, for example someone empties `wal.dir`, numbering restarts, and the converter refuses to overwrite a Parquet file from another segment instead of losing it. Alternative with no extra state, as Kafka does it: the converter never deletes the newest segment but cuts it down to its header, so the file names always carry the counter.

## Performance

- **Dedicated fsync thread (pipelined group commit).** Appends continue while the previous batch is being fsynced. At most about 2x on top of a large `max_batch`, so only worth it after the config levers (broker in-flight window, `max_batch`) are used. Not trivial:
  - The fsync thread needs a watermark: an fsync covers exactly the records written before it started. Acks are released up to that watermark, in arrival order.
  - Writes and fsyncs need coordination. The `BufWriter` has to be flushed before the fsync starts, so either a lock around flush, or unbuffered writes plus `sync_data` on a cloned file handle.
  - Rotation must wait for an in-flight fsync before renaming the segment.
  - A failed fsync must stop acks for everything appended since the last successful one, including records the writer thread added during the failed fsync. Same rule as today: the failure is fatal (see the comment on `Wal::commit`).

- **Ack before fsync, as an opt-in.** Ack after the records are handed to the OS (`write`, the `BufWriter` flushed), fsync only every N records or N ms. Trades durability for throughput and less flash wear:
  - Process crash (panic, OOM kill, systemd restart): no loss. The data is in the kernel's page cache and still reaches disk.
  - Power loss or kernel crash: acked records since the last fsync are lost, and the broker will not redeliver them. The loss is bounded by the fsync interval.
  - The ack must still wait for the flush from `BufWriter` to the OS. Data that is only in our own buffer dies with the process.
  - Same idea as PostgreSQL's `synchronous_commit = off` and Kafka's default of relying on the page cache.
  - Possible config: `durability = "fsync"` (default) or `"os"`, plus `fsync_interval_ms` for the second mode.
  - Recovery is unchanged: a torn tail after power loss is truncated as today.

## Robustness

- **Backpressure and disk-full handling.** A byte cap on `wal.dir` and a free-space floor. When either is reached, stop acking and pause the source. On ENOSPC, truncate to the last good record and retry.
- **Cut the uncertain batch after a failed fsync.** Today the records written since the last successful commit may stay in the sealed segment, and the broker redelivers them into the next one, so they can appear twice (ADR 7). Instead, `Wal` could remember the file length after each successful commit (a byte offset, not an entry count, because dropped-topic messages are in `pending` but not in the file). On a failed fsync it would truncate to that offset, fsync, and then exit. This is best effort: if the truncate fails, exit as today. It does not help after a kill or power loss, because the offset is not stored in the file; that would need commit markers in the WAL format. The gain is small, since at-least-once already allows duplicates, and it adds a path that runs only on disk errors.
- **TLS backend.** `rumqttc`'s default TLS feature pulls in `aws-lc-sys`, which needs cmake and is awkward to cross-compile. Decide between the `ring` backend and no TLS before targeting a device.

## Converter

- **More Parquet tuning.** `parquet.compression` is `none`, `snappy` or `zstd` (default zstd, default level). Candidates for further optional settings, each with a default in code: the zstd level, more codecs (gzip, lz4, brotli: each is a cargo feature of the `parquet` crate), delta encoding for timestamps, byte-stream-split for floats, page size, statistics level, row group size. Compression per column is possible, but needs a place in the mapping lines.
- **Cross-compiling zstd.** The `zstd` feature compiles C code (`zstd-sys`), which needs a C cross toolchain for a small-device target. Snappy is pure Rust. If that gets in the way, make zstd a cargo feature of this crate.
- **Handling of damaged segments.** A segment with a bad record before its end stops the converter with an error and stays in `wal.dir`, so the converter is stuck until someone looks at it. Later: convert the valid prefix and rename the segment to something like `.wal.damaged`, so conversion continues and the evidence stays (ADR 10 lists dead-letter handling as an open point).
- **A segment is sealed late.** Ingest seals a segment only at the UTC day change or on the next start (recovery). So the converter normally sees yesterday's file. A "seal now" signal or a size limit would hand data over sooner.
- **Lock file for the converter.** Two converters on one `wal.dir` would race on the same segments. Same lock as the ingest lock file idea.
- **Parquet metadata.** `s2p.segment_bytes` is used to recognize a file from an earlier, interrupted run. A content checksum would be stricter.
- **CSV quoting and several lines per message.** The CSV splitter cuts at the delimiter and trims spaces, with no quoted fields, and a message is one line. A real CSV reader (the `csv` crate) would handle quotes and escaped delimiters. Several lines in one message would mean several rows.
- **Nested explode.** One explode level only today. A second array inside the element (`@/samples`) would need a list of explode paths and a cross product per level. Wait for a real payload that needs it.
- **JSON parse cost.** Each message is parsed into a `serde_json::Value`, which allocates. If conversion of JSON segments is slow, parse into borrowed values or read only the pointed-to fields.
- **Per-record allocations in the converter.** Each record allocates a vector for its CSV values and a string per string column. Fine for now. If conversion of large segments is slow, reuse buffers.
- **Check `$name` sources at startup.** Names are resolved per segment, because only the segment header says which fields exist. A typo therefore fails when the first segment is converted, not when `convert` starts. The mqtt section could tell the converter the names in advance.
- **Timestamp formats.** `timestamp_ms` accepts epoch milliseconds and ISO 8601. Other formats (`22.12.2026 00:01:11`) would need a format string per column (an open point in ADR 10).

