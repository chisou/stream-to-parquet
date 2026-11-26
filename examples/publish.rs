//! Load generator: publish N telemetry messages with QoS 1 and exit only once
//! the broker has acknowledged every one of them. (`mosquitto_pub -l` exits
//! before that and loses whatever is still queued.)
//!
//! cargo run --release --example publish -- <host> <port> <topic> <count> [json]
//!
//! Without `json` every message is the same CSV line on `<topic>`. With
//! `json` the messages are random documents on `<topic>/dev-NNNN`, like
//!
//!   {"timestamp":"2026-11-17T12:00:00.007Z","source":"dev-0042",
//!    "position":{"lat":{"value":48.1},"lng":{"value":11.6},"alt":{"value":512.3}}}
//!
//! 1000 devices, each drifting by a small random step per message; the clock
//! advances 1 to 20 ms per message; 2% of the altitudes are null and 1% are
//! missing. A fixed seed makes every run produce the same stream.

use std::time::Instant;

use rumqttc::{Client, Event, MqttOptions, Packet, QoS};

const PAYLOAD: &str = "2.5991238, 1.29991921, 0.213319, 2026-12-22T00:01:11,222";

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (host, port, topic, count, json) = match args.as_slice() {
        [host, port, topic, count] => (host, port, topic, count, false),
        [host, port, topic, count, mode] if mode == "json" => (host, port, topic, count, true),
        _ => {
            eprintln!("usage: publish <host> <port> <topic> <count> [json]");
            std::process::exit(2);
        }
    };
    let port: u16 = port.parse().expect("port");
    let count: u64 = count.parse().expect("count");

    let mut opts = MqttOptions::new(format!("publish-{}", std::process::id()), host, port);
    opts.set_inflight(1000);
    let (client, mut connection) = Client::new(opts, 1000);

    let topic = topic.clone();
    let publisher = client.clone();
    std::thread::spawn(move || {
        if json {
            let mut generator = Generator::new();
            for _ in 0..count {
                let (device, payload) = generator.next();
                let topic = format!("{topic}/dev-{device:04}");
                publisher.publish(topic, QoS::AtLeastOnce, false, payload).expect("publish");
            }
        } else {
            for _ in 0..count {
                publisher.publish(&topic, QoS::AtLeastOnce, false, PAYLOAD).expect("publish");
            }
        }
    });

    let start = Instant::now();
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
            Err(e) => panic!("connection error: {e}"),
        }
    }
    let secs = start.elapsed().as_secs_f64();
    eprintln!("published and acked {acked} in {secs:.1} s = {:.0} msg/s", acked as f64 / secs);
}

const DEVICES: usize = 1000;

/// Random JSON documents. A tiny xorshift generator, so the example needs no
/// extra dependency and runs are repeatable.
struct Generator {
    state: u64,
    now_ms: i64,
    lat: Vec<f64>,
    lng: Vec<f64>,
    alt: Vec<f64>,
}

impl Generator {
    fn new() -> Generator {
        let mut g = Generator {
            state: 0x2545_F491_4F6C_DD1D,
            now_ms: 1_795_000_000_000, // 2026-10-18, UTC
            lat: Vec::new(),
            lng: Vec::new(),
            alt: Vec::new(),
        };
        for _ in 0..DEVICES {
            let (a, b, c) = (g.unit(), g.unit(), g.unit());
            g.lat.push(47.0 + a * 3.0);
            g.lng.push(8.0 + b * 5.0);
            g.alt.push(200.0 + c * 800.0);
        }
        g
    }

    fn next_u64(&mut self) -> u64 {
        self.state ^= self.state << 13;
        self.state ^= self.state >> 7;
        self.state ^= self.state << 17;
        self.state
    }

    /// Uniform in [0, 1).
    fn unit(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }

    /// A small step in [-scale, scale).
    fn step(&mut self, scale: f64) -> f64 {
        (self.unit() * 2.0 - 1.0) * scale
    }

    /// The device number and its next document.
    fn next(&mut self) -> (usize, String) {
        let device = (self.next_u64() % DEVICES as u64) as usize;
        self.now_ms += 1 + (self.next_u64() % 20) as i64;
        self.lat[device] += self.step(0.0005);
        self.lng[device] += self.step(0.0005);
        self.alt[device] += self.step(2.0);
        let timestamp = chrono::DateTime::from_timestamp_millis(self.now_ms)
            .expect("in range")
            .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
        let alt = match self.next_u64() % 100 {
            0 => String::new(), // missing
            1 | 2 => r#","alt":{"value":null}"#.to_owned(),
            _ => format!(r#","alt":{{"value":{:.1}}}"#, self.alt[device]),
        };
        let payload = format!(
            r#"{{"timestamp":"{timestamp}","source":"dev-{device:04}","position":{{"lat":{{"value":{:.6}}},"lng":{{"value":{:.6}}}{alt}}}}}"#,
            self.lat[device], self.lng[device],
        );
        (device, payload)
    }
}
