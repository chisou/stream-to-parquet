//! Helpers for the end-to-end tests: a real Mosquitto broker, the real
//! `stream-to-parquet` binary, a publisher, and a reader for the WAL. A test
//! builds a `TestEnv` and then only talks about brokers, services, and messages.
//!
//! Needs `mosquitto` on the PATH.

#![allow(dead_code)] // each test file uses only some of the helpers

use std::cell::Cell;
use std::collections::HashSet;
use std::fs;
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use rumqttc::{Client, Event, MqttOptions, Outgoing, Packet, QoS};
use tempfile::TempDir;

/// The compiled binary; cargo builds it before running integration tests.
const BIN: &str = env!("CARGO_BIN_EXE_stream-to-parquet");
/// The `client_id` of the service. The broker keeps its session under it.
const CLIENT_ID: &str = "e2e-service";
/// How long to wait for anything before the test fails.
const TIMEOUT: Duration = Duration::from_secs(30);

/// The text of message number `i`. Messages are numbered, so a test can tell
/// exactly which ones are missing.
pub fn payload(i: u64) -> String {
    format!("msg-{i:06}")
}

// ---------------------------------------------------------------------------
// The environment: broker, config, directories
// ---------------------------------------------------------------------------

pub struct TestEnv {
    // Fields drop in this order: the broker stops before its directory goes.
    _broker: Process,
    port: u16,
    config: PathBuf,
    wal_dir: PathBuf,
    /// How many times a service was started, for naming its log file.
    starts: Cell<usize>,
    dir: TempDir,
}

impl TestEnv {
    /// Start a broker, write the service's config, and create the service's
    /// persistent session with its subscription.
    ///
    /// The broker keeps that session while the service is down and queues the
    /// messages for it. Creating it first means no message can be published
    /// before the subscription exists. (The service's own "connected" log line
    /// comes before it subscribes, so waiting for it would not be enough.)
    pub fn start() -> TestEnv {
        let dir = TempDir::new().unwrap();
        let port = free_port();
        let broker = start_broker(dir.path(), port);
        let config = write_service_config(dir.path(), port);
        create_session(port);
        TestEnv {
            _broker: broker,
            port,
            config,
            wal_dir: dir.path().join("wal"),
            starts: Cell::new(0),
            dir,
        }
    }

    /// Start `stream-to-parquet ingest`. Its messages go to `service-<n>.log`.
    pub fn start_service(&self) -> Service {
        let n = self.starts.get();
        self.starts.set(n + 1);
        let child = Command::new(BIN)
            .arg("ingest")
            .arg(&self.config)
            .stderr(fs::File::create(self.log_path(n)).unwrap())
            .spawn()
            .expect("starting the service");
        Service(Process(child))
    }

    /// Publish `count` numbered messages (see `payload`) with QoS 1, as fast
    /// as the broker acknowledges them.
    pub fn publish(&self, count: u64) -> Publisher {
        Publisher(publish_in_background(self.port, count))
    }

    /// How many different messages are in the WAL right now.
    pub fn messages_in_wal(&self) -> usize {
        distinct(&wal_payloads(&self.wal_dir)).len()
    }

    /// Wait until messages 0..count are all in the WAL, and return how many
    /// records the WAL holds in total (more than `count` means duplicates,
    /// which are allowed). Panics with the missing messages and the logs of
    /// all service starts if that does not happen in time.
    pub fn wait_until_stored(&self, count: u64) -> usize {
        let expected: HashSet<String> = (0..count).map(payload).collect();
        let stored = wait_until_ok(|| distinct(&wal_payloads(&self.wal_dir)) == expected);
        let all = wal_payloads(&self.wal_dir);
        if !stored {
            let seen = distinct(&all);
            let missing: Vec<_> = expected.difference(&seen).take(5).collect();
            panic!(
                "{} messages are missing, e.g. {missing:?}\n{}",
                expected.len() - seen.len(),
                self.logs()
            );
        }
        all.len()
    }

    /// The log of every service start, one after the other.
    pub fn logs(&self) -> String {
        (0..self.starts.get())
            .map(|n| {
                let text = fs::read_to_string(self.log_path(n)).unwrap_or_default();
                format!("--- service start {n} ---\n{text}\n")
            })
            .collect()
    }

    fn log_path(&self, n: usize) -> PathBuf {
        self.dir.path().join(format!("service-{n}.log"))
    }
}

// ---------------------------------------------------------------------------
// The service and the publisher
// ---------------------------------------------------------------------------

/// A running `stream-to-parquet ingest`. It is killed when this value is dropped.
pub struct Service(Process);

impl Service {
    /// SIGKILL, like `kill -9`: no cleanup of any kind.
    pub fn kill(mut self) {
        self.0.kill();
    }
}

/// A publisher that is sending messages in the background.
pub struct Publisher(JoinHandle<()>);

impl Publisher {
    /// Wait until the broker has acknowledged every message.
    pub fn wait(self) {
        self.0.join().expect("the publisher failed");
    }
}

/// A child process that is killed when the test ends, also when it fails.
struct Process(Child);

impl Process {
    fn kill(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        self.kill();
    }
}

// ---------------------------------------------------------------------------
// Broker and config
// ---------------------------------------------------------------------------

fn free_port() -> u16 {
    // The listener is dropped at the end of the statement, which frees the port.
    TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
}

fn start_broker(dir: &Path, port: u16) -> Process {
    let conf = dir.join("mosquitto.conf");
    fs::write(
        &conf,
        format!(
            "listener {port} 127.0.0.1\n\
             allow_anonymous true\n\
             max_inflight_messages 1000\n\
             max_queued_messages 0\n\
             persistence false\n"
        ),
    )
    .unwrap();
    let child = Command::new("mosquitto")
        .arg("-c")
        .arg(&conf)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("mosquitto must be on the PATH");
    let broker = Process(child);
    wait_until("the broker to accept connections", || {
        TcpStream::connect(("127.0.0.1", port)).is_ok()
    });
    broker
}

fn write_service_config(dir: &Path, port: u16) -> PathBuf {
    let path = dir.join("config.toml");
    fs::write(
        &path,
        format!(
            r#"[wal]
dir = "{wal}"
max_batch = 100

[mqtt]
host = "127.0.0.1"
port = {port}
client_id = "{CLIENT_ID}"
topics = ["sensors/#"]
keep_alive_secs = 30

[csv]
delimiter = ","

[csv.mapping]
text = {{ source = "$payload", type = "string" }}

[parquet]
dir = "{parquet}"
"#,
            wal = dir.join("wal").display(),
            parquet = dir.join("parquet").display(),
        ),
    )
    .unwrap();
    path
}

// ---------------------------------------------------------------------------
// MQTT
// ---------------------------------------------------------------------------

/// Connect once under the service's `client_id` with a persistent session and
/// subscribe, so the broker queues messages for it from now on.
fn create_session(port: u16) {
    let mut opts = MqttOptions::new(CLIENT_ID, "127.0.0.1", port);
    opts.set_clean_session(false);
    let (client, mut connection) = Client::new(opts, 10);
    client.subscribe("sensors/#", QoS::AtLeastOnce).unwrap();
    for event in connection.iter() {
        match event {
            Ok(Event::Incoming(Packet::SubAck(_))) => break,
            Ok(_) => {}
            Err(e) => panic!("creating the session failed: {e}"),
        }
    }
    client.disconnect().unwrap();
    // Let the disconnect reach the broker before the service connects.
    for event in connection.iter() {
        if event.is_err() || matches!(event, Ok(Event::Outgoing(Outgoing::Disconnect))) {
            break;
        }
    }
}

/// Publish `count` messages with QoS 1 as fast as the broker acknowledges
/// them, so the service always has a backlog when it is killed. Ends when the
/// broker has acknowledged all of them.
fn publish_in_background(port: u16, count: u64) -> JoinHandle<()> {
    thread::spawn(move || {
        let mut opts = MqttOptions::new("e2e-publisher", "127.0.0.1", port);
        opts.set_inflight(100);
        let (client, mut connection) = Client::new(opts, 100);
        thread::spawn(move || {
            for i in 0..count {
                client.publish("sensors/t", QoS::AtLeastOnce, false, payload(i)).unwrap();
            }
        });
        let mut acked = 0;
        for event in connection.iter() {
            match event {
                Ok(Event::Incoming(Packet::PubAck(_))) => {
                    acked += 1;
                    if acked == count {
                        break;
                    }
                }
                Ok(_) => {}
                Err(e) => panic!("the publisher lost its connection: {e}"),
            }
        }
    })
}

// ---------------------------------------------------------------------------
// Reading the WAL
// ---------------------------------------------------------------------------

/// The payload of every record in every segment of `wal_dir`, found with the
/// `dump` command. The records of a segment that is still being written are
/// included: a torn last record is simply not listed.
fn wal_payloads(wal_dir: &Path) -> Vec<String> {
    let Ok(entries) = fs::read_dir(wal_dir) else { return Vec::new() };
    let mut files: Vec<PathBuf> = entries
        .map(|e| e.unwrap().path())
        .filter(|p| p.file_name().unwrap().to_str().unwrap().starts_with("seg-"))
        .collect();
    files.sort();

    let mut payloads = Vec::new();
    for file in files {
        let out = Command::new(BIN).arg("dump").arg(&file).output().unwrap();
        if !out.status.success() {
            continue; // the segment was renamed while we looked at it
        }
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            // Header lines start with "static" or "fields"; a record line is
            // "<time> topic=<topic> <payload>", and our payloads have no spaces.
            if line.starts_with("static ") || line.starts_with("fields ") {
                continue;
            }
            if let Some(last) = line.split_whitespace().last() {
                payloads.push(last.to_owned());
            }
        }
    }
    payloads
}

fn distinct(payloads: &[String]) -> HashSet<String> {
    payloads.iter().cloned().collect()
}

// ---------------------------------------------------------------------------
// Waiting
// ---------------------------------------------------------------------------

fn wait_until_ok(mut condition: impl FnMut() -> bool) -> bool {
    let start = Instant::now();
    while start.elapsed() < TIMEOUT {
        if condition() {
            return true;
        }
        thread::sleep(Duration::from_millis(250));
    }
    false
}

fn wait_until(what: &str, condition: impl FnMut() -> bool) {
    assert!(wait_until_ok(condition), "timed out waiting for {what}");
}
