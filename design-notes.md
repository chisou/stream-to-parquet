# Design notes

## Mission statement

## Design principles

Bullets to cover in the design document later. Decisions with alternatives belong in `adr.md`, ideas for later in `dev-ideas.md`. This file holds what the design document must explain.

## Stopping the service

- A crash is a valid way to stop. `kill -9`, an OOM kill, SIGTERM from `systemctl stop` (not handled), and power loss are all safe. No shutdown step is needed.
- Why it is safe: every acknowledged message was fsynced before its ack, and the source redelivers every message that was not acknowledged. Recovery on the next start truncates a torn tail and seals the segment.
- The costs: a recovery log line on the next start, and a possible duplicate (a message that was fsynced but not yet acknowledged when the process died is delivered again).
- Related: graceful shutdown in `dev-ideas.md`, ADR 8 (a failed fsync relies on the same recovery).

## Converter handover

- `convert` reads only sealed `.wal` segments. The rename from `.wal.open` to `.wal` is the handover, so ingest and converter need no lock between them.
- Per segment: write `.parquet.tmp`, fsync, rename to `.parquet`, fsync the directory, delete the segment, fsync the WAL directory. Each step is safe to interrupt: the next run starts over, or sees from the file's metadata that the segment was already converted and only deletes it.
- A Parquet file from a different segment is never overwritten. A damaged segment is neither converted nor deleted. Both stop the run with an error.
- The segment counter is stored in `next-seq` and in the segment file names, so deleting converted segments never reuses a number.

## Flattening and bad values

- The converter's schema comes from `[csv.mapping]`: a closed list of `name = { source = ..., type = "..." }` lines in file order. There is no type inference, because Parquet needs the schema before the first row and a column must have the same type in every file.
- Columns are nullable. Empty values are null without a report. Values that do not fit are null and reported once per column and segment, with the first example, so a wrong config gives one line, not one per message.
- The WAL segment is deleted after conversion, so the original text would be lost. That is why a column with more than half bad values stops the conversion and leaves the segment in place: a wrong type shows up on the first run and nothing is lost.
- To keep the raw text for reprocessing, map `"$payload"` as a string column.


## Converter memory

- The converter holds one row group in memory, because Parquet stores each column of a row group contiguously and the input arrives row by row. One row group is `ROW_GROUP_ROWS` (100,000) rows, a fixed constant.
- Estimate: rows times bytes per row, plus the writer's working copy of one column. Measured: 36 MB peak for 1M records with 8 columns including an 87-byte string.
- Memory is not a critical limit here. The tool is not meant for small devices in most deployments, so the estimate is enough and an occasional overshoot is acceptable. There is no memory setting.

## JSON and explode

- `[json]` replaces `[csv]`; exactly one payload format is set. JSON sources are JSON Pointers (RFC 6901): `"/device/id"` from the whole message, `"@/temp"` from the exploded element, `"@"` for the element itself.
- Explode turns one message with an array into one row per element. Values from outside the array (device id, timestamp of the message) repeat in every row. An empty array gives no rows, and nothing is reported.
- `json.explode` is optional (like the MQTT credentials): leaving it out means one row per message. The config rule is "no defaults, but optional is fine when leaving a setting out has its own obvious meaning".
- Missing keys and `null` are null without a report, because sensors often leave fields out. A wrong type (text in a number column, an object in a number column) is reported and counted in rows, with the same rule that stops the conversion if more than half of a column fails.

## Compression and tuning settings

- Tuning settings are optional with a default that is fixed in code. `parquet.compression` is the first (`none`, `snappy`, `zstd`; default `zstd`). Settings that describe the deployment (paths, hosts, topics, the mapping) have no default.
- `configuration.md` documents every setting with its default, and `convert` logs the values it uses (`convert: compression = zstd (default)`), so the defaults are visible without being written into every config file.
- Measured on 1M random JSON documents (180 MB of WAL): 35.0 MB uncompressed, 30.5 MB snappy, 25.6 MB zstd. Conversion time was the same for all three (about 2.0 s), because parsing the JSON dominates. This is one data set; real payloads will compress differently.
