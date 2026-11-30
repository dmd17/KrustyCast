//! End-to-end workload and checker for a KrustyCast cluster under faults.
//!
//! Publishers send numbered messages at a steady rate; a consumer follows
//! the feed. Each message's payload names it (client, incarnation, client
//! seqno), so the end of a run can check, whatever faults were injected
//! (`krusty-node/tests/processes.rs` injects them itself; the `krusty-chaos`
//! binary runs against a cluster that Chaos Mesh disturbs, deploy/chaos):
//! - the feed is gap-free from 1 and holds no message twice;
//! - every ACCEPTED message is in the feed at the position it named, with
//!   its own payload, and the feed holds only accepted messages;
//! - every node serves the same stream (RECOVER from each node alone);
//! - the feed's timestamps (the leader's clock, made monotonic across
//!   leaders) never go backwards;
//! - liveness: after the faults end, everything is answered in time.

use krusty_client::{
    Consumer, ConsumerConfig, ConsumerEvent, GapPolicy, Publisher, PublisherConfig, PublisherEvent,
};
use krusty_wire::ingress::Append;
use krusty_wire::stream::{self, Frame};
use std::collections::HashSet;
use std::io;
use std::net::{SocketAddrV4, UdpSocket};
use std::time::{Duration, Instant};

/// A message's payload names it: client, incarnation, client seqno.
pub fn payload(client: u32, inc: u64, seq: u64) -> [u8; 20] {
    let mut p = [0u8; 20];
    p[..4].copy_from_slice(&client.to_le_bytes());
    p[4..12].copy_from_slice(&inc.to_le_bytes());
    p[12..].copy_from_slice(&seq.to_le_bytes());
    p
}

pub struct WorkloadConfig {
    /// Nodes' ingress addresses, in node id order.
    pub ingress: Vec<SocketAddrV4>,
    /// Nodes' recovery addresses, in node id order.
    pub recovery: Vec<SocketAddrV4>,
    /// Where the nodes send the feed (this process binds it).
    pub feed: SocketAddrV4,
    pub stream_id: u64,
    pub publishers: u32,
    /// Messages per second per publisher.
    pub rate: u64,
}

struct Client {
    id: u32,
    p: Publisher,
    inc: u64,
    /// ((incarnation, client seqno), global seqno).
    accepted: Vec<((u64, u64), u64)>,
    failed: u64,
    restarts: u64,
    next_seq: u64,
    sent: u64,
}

pub struct Workload {
    clients: Vec<Client>,
    consumer: Consumer,
    /// The feed as the consumer delivered it: payload of seqno k + 1 at k.
    pub feed: Vec<Vec<u8>>,
    /// The last timestamp the feed carried.
    last_ts: u64,
    lost: u64,
    rate: u64,
    start: Instant,
    sending: bool,
    stream_id: u64,
    recovery: Vec<SocketAddrV4>,
}

/// What a run that passed did.
#[derive(Debug)]
pub struct Summary {
    pub messages: u64,
    pub restarts: Vec<u64>,
}

impl Workload {
    pub fn new(cfg: WorkloadConfig) -> io::Result<Workload> {
        let clients = (1..=cfg.publishers)
            .map(|id| {
                let mut pc = PublisherConfig::new(id, cfg.ingress.clone());
                pc.max_attempts = u32::MAX;
                let p = Publisher::new(pc)?;
                Ok(Client {
                    id,
                    inc: p.incarnation(),
                    p,
                    accepted: Vec::new(),
                    failed: 0,
                    restarts: 0,
                    next_seq: 1,
                    sent: 0,
                })
            })
            .collect::<io::Result<Vec<_>>>()?;
        let mut cc = ConsumerConfig::new(cfg.feed, cfg.recovery.clone());
        cc.stream_id = Some(cfg.stream_id);
        cc.start_seqno = Some(1);
        cc.gap_policy = GapPolicy::Wait;
        cc.max_payload = 64;
        Ok(Workload {
            clients,
            consumer: Consumer::new(cc)?,
            feed: Vec::new(),
            last_ts: 0,
            lost: 0,
            rate: cfg.rate,
            start: Instant::now(),
            sending: true,
            stream_id: cfg.stream_id,
            recovery: cfg.recovery,
        })
    }

    /// Stops submitting new messages (outstanding ones are still resent).
    pub fn stop_sending(&mut self) {
        self.sending = false;
    }

    /// Submits what the rate allows, then polls publishers and consumer.
    /// An error is a violation seen on the way (REJECTED, an out-of-order
    /// feed, an end of stream).
    pub fn step(&mut self) -> Result<(), String> {
        let elapsed = self.start.elapsed().as_secs_f64();
        for c in &mut self.clients {
            while self.sending && (c.sent as f64) < elapsed * self.rate as f64 {
                // Seqnos run 1, 2, ... within an incarnation.
                let m = payload(c.id, c.inc, c.next_seq);
                match c.p.submit(Append::Unconditional, &m) {
                    Ok(seq) if seq == c.next_seq => {}
                    Ok(seq) => {
                        return Err(format!(
                            "client {}: seqno {seq}, expected {}",
                            c.id, c.next_seq
                        ));
                    }
                    Err(_) => break, // window full: later
                }
                c.next_seq += 1;
                c.sent += 1;
            }
        }
        let mut err = None;
        for c in &mut self.clients {
            let (id, inc) = (c.id, &mut c.inc);
            let (acc, failed, restarts, next_seq) = (
                &mut c.accepted,
                &mut c.failed,
                &mut c.restarts,
                &mut c.next_seq,
            );
            c.p.poll(|e| match e {
                PublisherEvent::Accepted {
                    client_seqno,
                    global_seqno,
                } => acc.push(((*inc, client_seqno), global_seqno)),
                PublisherEvent::Failed { .. } => *failed += 1,
                PublisherEvent::Restarted { incarnation } => {
                    *inc = incarnation;
                    *next_seq = 1;
                    *restarts += 1;
                }
                PublisherEvent::Rejected { .. } => {
                    err = Some(format!("client {id}: unexpected REJECTED"))
                }
            })
            .map_err(|e| format!("client {id}: {e}"))?;
        }
        let (feed, lost, last_ts) = (&mut self.feed, &mut self.lost, &mut self.last_ts);
        self.consumer
            .poll(|e| match e {
                ConsumerEvent::Message(d) => {
                    if d.seqno != feed.len() as u64 + 1 {
                        err = Some(format!(
                            "feed out of order: {} after {}",
                            d.seqno,
                            feed.len()
                        ));
                    }
                    if d.timestamp_ns < *last_ts {
                        err = Some(format!(
                            "feed timestamp went back at seqno {}: {} after {}",
                            d.seqno, d.timestamp_ns, last_ts
                        ));
                    }
                    *last_ts = d.timestamp_ns;
                    feed.push(d.payload.to_vec());
                }
                ConsumerEvent::Lost { count } => *lost += count,
                ConsumerEvent::EndOfStream => err = Some("unexpected end of stream".into()),
            })
            .map_err(|e| format!("consumer: {e}"))?;
        err.map_or(Ok(()), Err)
    }

    /// Messages submitted and not answered, per publisher.
    pub fn in_flight(&self) -> Vec<usize> {
        self.clients.iter().map(|c| c.p.in_flight()).collect()
    }

    /// The highest global seqno any publisher was told.
    pub fn top_accepted(&self) -> u64 {
        self.clients
            .iter()
            .flat_map(|c| c.accepted.iter().map(|a| a.1))
            .max()
            .unwrap_or(0)
    }

    /// Every message answered, and the feed holds everything accepted.
    pub fn settled(&self) -> bool {
        self.clients.iter().all(|c| c.p.in_flight() == 0)
            && self.feed.len() as u64 >= self.top_accepted()
    }

    /// Steps for `d` more (late frames on their way to the feed).
    pub fn linger(&mut self, d: Duration) -> Result<(), String> {
        let deadline = Instant::now() + d;
        while Instant::now() < deadline {
            self.step()?;
            std::thread::sleep(Duration::from_millis(5));
        }
        Ok(())
    }

    /// Where each node's stream departs from the feed, as far as each node
    /// serves it (for a run that did not settle).
    pub fn divergence(&self) -> Vec<String> {
        divergence(&self.recovery, self.stream_id, &self.feed)
    }

    /// The end-of-run safety checks.
    pub fn check(&self) -> Result<Summary, String> {
        if self.lost > 0 {
            return Err(format!("the consumer reported {} lost", self.lost));
        }
        let mut seen = HashSet::new();
        for (k, m) in self.feed.iter().enumerate() {
            if !seen.insert(m.clone()) {
                return Err(format!("message twice in the feed (at {})", k + 1));
            }
        }
        let mut accepted = 0u64;
        for c in &self.clients {
            if c.failed > 0 {
                return Err(format!("client {}: {} messages failed", c.id, c.failed));
            }
            for &((inc, seq), g) in &c.accepted {
                accepted += 1;
                let at = self.feed.get(g as usize - 1).ok_or_else(|| {
                    format!("ACCEPTED at {g} beyond the feed ({})", self.feed.len())
                })?;
                if at[..] != payload(c.id, inc, seq)[..] {
                    return Err(format!(
                        "ACCEPTED {} {inc}/{seq} at {g}: another message there",
                        c.id
                    ));
                }
            }
        }
        let last = self.feed.len() as u64;
        if accepted != last {
            return Err(format!(
                "feed holds {last} messages, {accepted} were ACCEPTED"
            ));
        }
        for (k, r) in self.recovery.iter().enumerate() {
            let (s, why) = stream_of(*r, self.stream_id, last, Duration::from_secs(30));
            if let Some(why) = why {
                return Err(format!("node {}: {why}", k + 1));
            }
            if s != self.feed {
                return Err(format!("node {} serves a different stream", k + 1));
            }
        }
        Ok(Summary {
            messages: last,
            restarts: self.clients.iter().map(|c| c.restarts).collect(),
        })
    }
}

/// Reads messages 1..=last from `node`'s recovery address alone, for at
/// most `wait`: what it served, and why it stopped short, if it did.
pub fn stream_of(
    node: SocketAddrV4,
    stream_id: u64,
    last: u64,
    wait: Duration,
) -> (Vec<Vec<u8>>, Option<String>) {
    let sock = UdpSocket::bind("0.0.0.0:0").expect("bind");
    sock.set_read_timeout(Some(Duration::from_millis(50)))
        .expect("timeout");
    let mut got: Vec<Vec<u8>> = Vec::new();
    let mut req = [0u8; 64];
    let mut buf = vec![0u8; 65_536];
    let deadline = Instant::now() + wait;
    while (got.len() as u64) < last {
        if Instant::now() > deadline {
            let why = format!("stuck at {} of {last}", got.len());
            return (got, Some(why));
        }
        let from = got.len() as u64 + 1;
        let count = (last + 1 - from).min(1024);
        let n = stream::encode_recover(&mut req, stream_id, from, count).expect("encode");
        let _ = sock.send_to(&req[..n], node);
        while let Ok(n) = sock.recv(&mut buf) {
            match Frame::decode(&buf[..n]) {
                Ok(Frame::Data(d)) => {
                    for m in d.messages() {
                        if m.seqno == got.len() as u64 + 1 && m.seqno <= last {
                            got.push(m.payload.to_vec());
                        }
                    }
                }
                Ok(Frame::Unavailable { .. }) => {
                    return (got, Some(format!("UNAVAILABLE from {from}")));
                }
                _ => {}
            }
        }
    }
    (got, None)
}

/// Where each node's stream departs from `feed` (a safety violation), as
/// far as each node serves it.
pub fn divergence(recovery: &[SocketAddrV4], stream_id: u64, feed: &[Vec<u8>]) -> Vec<String> {
    let mut out = Vec::new();
    for (k, r) in recovery.iter().enumerate() {
        let (s, why) = stream_of(*r, stream_id, feed.len() as u64, Duration::from_secs(3));
        if let Some(i) = s.iter().zip(feed).position(|(a, b)| a != b) {
            out.push(format!(
                "node {} differs from the feed at seqno {}",
                k + 1,
                i + 1
            ));
        } else if s.len() < feed.len() {
            // What the feed published, no node may forget: ACCEPTED data lost.
            out.push(format!(
                "node {} agrees with the feed but serves only {} of {} ({})",
                k + 1,
                s.len(),
                feed.len(),
                why.unwrap_or_default()
            ));
        }
    }
    out
}
