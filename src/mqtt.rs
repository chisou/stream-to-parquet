//! MQTT ingest: subscribe, append every message to the WAL, acknowledge to the
//! broker only after the WAL has fsynced it.
//!
//! Delivery guarantee: **at-least-once**. If we crash or lose the connection
//! after the fsync but before the broker receives our ack, the broker sends
//! the message again and it appears twice in the WAL. MQTT gives no stable
//! message ID, so these duplicates cannot be detected here.
//!
//! For redelivery to work the broker must keep our session, hence a fixed
//! `client_id` and `clean_session = false`.
//!
//! # What goes into the WAL
//!
//! Segment header statics: `source`, `broker`, `client_id`, `filters`.
//! The topic depends on the subscription:
//!
//! * exactly one filter without wildcards: every message has that topic, so
//!   it is a header static and records carry no fields;
//! * otherwise: `topic` is a per-record field.
//!
//! # Topic check
//!
//! We never expect a topic we did not subscribe to, except in one case: the
//! persistent session. The broker keeps our subscriptions (and the messages
//! queued for them) under the `client_id`, and we never unsubscribe. After a
//! config change it can therefore still send topics that no configured filter
//! covers.
//!
//! These must not reach the WAL. With a static topic the header says every
//! record has that topic, so a stray message would be stored under a wrong
//! label and nobody could tell later. With a wildcard filter the label would
//! be right, but the data was not asked for. Such messages are logged (once
//! per topic), acked so the broker stops resending them, and dropped.
//!
//! In normal operation this check never fires. It costs one topic match per
//! message.

use std::collections::HashSet;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Result, bail};
use rumqttc::{Client, Event, MqttOptions, Packet, Publish, QoS};

use crate::config::{Config, MqttConfig};
use crate::wal::{SegmentHeader, Wal};

/// How often the loop wakes up when nothing is pending. This bounds how late
/// an idle rotation can happen.
const TICK: Duration = Duration::from_millis(50);
/// While messages are pending: how long to wait for another one before
/// committing. Short, because the broker sends only a limited number of
/// un-acked messages (Mosquitto: 20 by default) and then waits for our acks.
const LINGER: Duration = Duration::from_millis(1);
/// Pause after a connection error. rumqttc reconnects on the next poll, so
/// this only prevents a busy loop while the broker is down.
const RECONNECT_PAUSE: Duration = Duration::from_secs(1);
/// Stop logging new unexpected topics after this many distinct ones.
const MAX_LOGGED_UNEXPECTED: usize = 100;

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).map_or(0, |d| d.as_millis() as u64)
}

/// The topic is static if the subscription can only ever deliver one topic.
fn static_topic(cfg: &MqttConfig) -> Option<&str> {
    match cfg.topics.as_slice() {
        [only] if !only.contains(['+', '#']) => Some(only),
        _ => None,
    }
}

fn segment_header(cfg: &MqttConfig) -> SegmentHeader {
    let mut statics = vec![
        ("source".to_owned(), "mqtt".to_owned()),
        ("broker".to_owned(), format!("{}:{}", cfg.host, cfg.port)),
        ("client_id".to_owned(), cfg.client_id.clone()),
        // Informational. MQTT topics may contain commas, so do not parse this back.
        ("filters".to_owned(), cfg.topics.join(",")),
    ];
    let fields = match static_topic(cfg) {
        Some(topic) => {
            statics.push(("topic".to_owned(), topic.to_owned()));
            vec![]
        }
        None => vec!["topic".to_owned()],
    };
    SegmentHeader { statics, fields }
}

/// MQTT topic matching as in the spec (section 4.7). `+` matches one level,
/// a trailing `#` matches any number of levels, including none. Topics
/// starting with `$` are only matched by filters that do not start with a
/// wildcard.
pub fn topic_matches(topic: &str, filter: &str) -> bool {
    if topic.starts_with('$') && filter.starts_with(['+', '#']) {
        return false;
    }
    let mut levels = topic.split('/');
    for f in filter.split('/') {
        if f == "#" {
            return true;
        }
        match levels.next() {
            Some(level) if f == "+" || f == level => {}
            _ => return false,
        }
    }
    levels.next().is_none()
}

pub fn run(cfg: &Config) -> Result<()> {
    let mut wal = Wal::open(&cfg.wal.dir, &segment_header(&cfg.mqtt))?;
    let topic_is_static = static_topic(&cfg.mqtt).is_some();

    let mut opts = MqttOptions::new(&cfg.mqtt.client_id, &cfg.mqtt.host, cfg.mqtt.port);
    opts.set_keep_alive(Duration::from_secs(cfg.mqtt.keep_alive_secs));
    opts.set_clean_session(false); // broker keeps the session and redelivers un-acked messages
    opts.set_manual_acks(true); // we decide when a message counts as received
    if let (Some(user), Some(pass)) = (&cfg.mqtt.username, &cfg.mqtt.password) {
        opts.set_credentials(user, pass);
    }

    let (client, mut connection) = Client::new(opts, 1024);

    // A dedicated thread drives the connection and forwards every event.
    // It must block in `iter()` and never time out: rumqttc's poll is not
    // safe to cancel while it is sending a request, and a cancelled ack is
    // lost. Lost acks fill the broker's in-flight window until it stops
    // sending. The main thread instead waits on this channel, which is safe
    // to time out. The channel is unbounded so this thread never blocks; its
    // size is limited by the broker's in-flight window.
    let (events_tx, events) = mpsc::channel();
    std::thread::Builder::new().name("mqtt-connection".into()).spawn(move || {
        for event in connection.iter() {
            let failed = event.is_err();
            if events_tx.send(event).is_err() {
                return; // main thread has exited
            }
            if failed {
                // pause a bit before continuing to prevent a busy loop if the
                // broker is down; connection.iter() will reconnect automatically
                std::thread::sleep(RECONNECT_PAUSE);
            }
        }
    })?;

    // Messages received but not yet acked. MQTT requires acks in the order
    // the messages arrived, so dropped messages wait in here too.
    let mut pending: Vec<Publish> = Vec::new();
    let mut unexpected_topics: HashSet<String> = HashSet::new();

    loop {
        // Group commit: keep collecting while messages arrive back to back,
        // commit as soon as the stream pauses or the batch is full. A steady
        // stream adds at least one message per LINGER, so a batch never
        // waits longer than about max_batch × LINGER.
        let wait = if pending.is_empty() { TICK } else { LINGER };
        let mut paused = false;
        match events.recv_timeout(wait) {
            Ok(Ok(Event::Incoming(Packet::Publish(publish)))) => {
                // Topic check (see module docs): only for stale subscriptions
                // left in the broker's session. The message is still acked
                // below, in order, like every other one.
                if cfg.mqtt.topics.iter().any(|f| topic_matches(&publish.topic, f)) {
                    let fields: &[&str] = if topic_is_static { &[] } else { &[&publish.topic] };
                    wal.append(now_ms(), fields, &publish.payload)?;
                } else {
                    log_unexpected_topic(&mut unexpected_topics, &publish.topic);
                }
                pending.push(publish);
            }
            Ok(Ok(Event::Incoming(Packet::ConnAck(_)))) => {
                eprintln!("mqtt: connected to {}:{}", cfg.mqtt.host, cfg.mqtt.port);
                // Subscribing again after every (re)connect is harmless and
                // keeps this code independent of whether the broker kept our session.
                for topic in &cfg.mqtt.topics {
                    client.subscribe(topic, QoS::AtLeastOnce)?;
                }
            }
            Ok(Ok(_)) => {} // pings, subscribe acks, outgoing events: not interesting
            Ok(Err(e)) => {
                eprintln!("mqtt: connection error: {e}");
                // Anything still pending is already in the WAL buffer; make it
                // durable. We cannot ack it on a new connection (packet IDs are
                // per connection), so the broker will redeliver it: a duplicate.
                if !pending.is_empty() {
                    wal.commit()?;
                    pending.clear();
                }
            }
            Err(RecvTimeoutError::Timeout) => paused = true,
            Err(RecvTimeoutError::Disconnected) => bail!("mqtt event loop stopped"),
        }

        // A pause also covers an idle service, which wakes up every TICK.
        let due = paused || pending.len() >= cfg.wal.max_batch;
        if due {
            if !pending.is_empty() {
                wal.commit()?; // durable first...
                for publish in pending.drain(..) {
                    client.ack(&publish)?; // ...then acknowledge
                }
            }
            // Nothing is pending now, so sealing a stale segment is a clean cut.
            wal.rotate_if_needed(now_ms())?;
        }
    }
}

/// Log each unexpected topic once. A stale wildcard subscription could
/// deliver many distinct topics, so stop after a fixed number.
fn log_unexpected_topic(seen: &mut HashSet<String>, topic: &str) {
    if seen.len() >= MAX_LOGGED_UNEXPECTED || seen.contains(topic) {
        return;
    }
    seen.insert(topic.to_owned());
    eprintln!(
        "mqtt: dropping message on topic {topic:?}, which no configured filter covers. \
         Probably a subscription left over from an earlier config under the same client_id; \
         change client_id or connect once with a clean session to clear it."
    );
    if seen.len() == MAX_LOGGED_UNEXPECTED {
        eprintln!("mqtt: further unexpected topics are dropped without logging");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mqtt(topics: &[&str]) -> MqttConfig {
        MqttConfig {
            host: "broker".into(),
            port: 1883,
            client_id: "c1".into(),
            topics: topics.iter().map(|t| t.to_string()).collect(),
            username: None,
            password: None,
            keep_alive_secs: 30,
        }
    }

    #[test]
    fn matching_follows_the_spec() {
        assert!(topic_matches("a/b", "a/b"));
        assert!(!topic_matches("a/b", "a/c"));
        assert!(topic_matches("a/b/c", "a/+/c"));
        assert!(!topic_matches("a/b/c/d", "a/+/c"));
        assert!(topic_matches("a/b/c", "a/#"));
        assert!(topic_matches("a", "a/#")); // `#` includes the parent level
        assert!(topic_matches("a/b", "#"));
        assert!(!topic_matches("a/b", "a"));
        assert!(!topic_matches("a", "a/b"));
        assert!(topic_matches("a//b", "a/+/b")); // empty levels are levels
        assert!(!topic_matches("$SYS/x", "#"));
        assert!(!topic_matches("$SYS/x", "+/x"));
        assert!(topic_matches("$SYS/x", "$SYS/#"));
    }

    #[test]
    fn single_exact_topic_goes_into_the_header() {
        let h = segment_header(&mqtt(&["sensors/a"]));
        assert!(h.fields.is_empty());
        assert!(h.statics.contains(&("topic".into(), "sensors/a".into())));
    }

    #[test]
    fn wildcards_or_several_filters_make_topic_a_field() {
        for topics in [&["sensors/#"][..], &["sensors/+/t"], &["a", "b"]] {
            let h = segment_header(&mqtt(topics));
            assert_eq!(h.fields, vec!["topic"]);
            assert!(!h.statics.iter().any(|(k, _)| k == "topic"));
        }
    }
}
