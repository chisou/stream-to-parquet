//! End-to-end test: no message is lost when the service is killed mid-stream.
//!
//! The promise of the design: a message is acknowledged to the broker only
//! after it is fsynced, and the broker delivers every message again that was
//! not acknowledged. So however often the service dies, every message that was
//! published ends up in the WAL at least once (duplicates are allowed).
//!
//! The test needs `mosquitto` on the PATH, so it is ignored by default:
//!
//!     cargo test --test ingest_durability -- --ignored --nocapture
//!
//! The broker, service, and publisher helpers are in `support/mod.rs`.

mod support;

use std::thread;
use std::time::Duration;

use support::TestEnv;

const MESSAGES: u64 = 200_000;

/// A kill only finds unwritten messages in a small part of each commit cycle,
/// so one kill proves little. Many kills at different moments do.
const KILLS: usize = 60;

#[test]
#[ignore = "needs mosquitto on the PATH"]
fn no_message_is_lost_when_the_service_is_killed_repeatedly() {
    let env = TestEnv::start();
    let publisher = env.publish(MESSAGES);

    // Kill the service again and again while the stream runs. The broker queues
    // what is published while it is down.
    for round in 0..KILLS {
        let service = env.start_service();
        thread::sleep(time_before_kill(round));
        service.kill();
    }
    assert!(
        (env.messages_in_wal() as u64) < MESSAGES,
        "all messages were stored before the last kill, so the kills tested nothing"
    );

    // The last start is left alone and has to store everything that is still missing.
    let _last = env.start_service();
    publisher.wait();
    let records = env.wait_until_stored(MESSAGES);

    eprintln!(
        "published {MESSAGES}, killed {KILLS} times, records in the WAL: {records}, duplicates: {}",
        records as u64 - MESSAGES
    );
    // A start after a kill found the segment of the killed service still open.
    assert!(env.logs().contains("sealed recovered segment"), "no start recovered a segment");
}

/// 20 to 109 ms, different every round, so the kills land at different points
/// of the service's work: waiting for messages, writing a batch, fsyncing.
fn time_before_kill(round: usize) -> Duration {
    Duration::from_millis(20 + (round as u64 * 37) % 90)
}
