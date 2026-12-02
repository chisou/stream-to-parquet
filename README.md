# stream-to-parquet

Turns a message stream into Parquet files for analytics. MQTT is the source today, with CSV or JSON payloads.

The core idea: messages are made durable first, in a simple append-only log (the WAL), and only then acknowledged. A separate converter later turns the log into Parquet files.

The design is in [design.md](docs/design.md). Decisions and their reasons are in [adr.md](docs/adr.md), and ideas for later are in [dev-ideas.md](docs/dev-ideas.md).

## Commands

```
stream-to-parquet ingest <config.toml>    write MQTT messages to the WAL
stream-to-parquet convert <config.toml>   turn sealed WAL segments into Parquet files
stream-to-parquet dump <segment-file>     print the records of a WAL segment
```

[configuration.md](docs/configuration.md) describes every setting, with complete examples.

## Build and test

Needs a Rust toolchain (stable).

```
cargo build --release
cargo test                                                     # unit tests
cargo test --test ingest_durability -- --ignored --nocapture   # end-to-end, needs mosquitto on the PATH
```

- The unit tests cover the WAL format and recovery, the converter and its mapping rules, the config, including the examples in configuration.md, and topic matching.
- The end-to-end test runs a real Mosquitto broker and the real binary. It kills Ingest 60 times in the middle of a stream and checks that no message is missing afterwards.
- Performance is measured by hand with the load generator `examples/publish.rs` and is not asserted in tests: `cargo run --release --example publish -- <host> <port> <topic> <count> [json]`.
