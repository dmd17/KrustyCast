//! `krusty-chaos`: runs the workload against a running cluster (faults are
//! injected from outside, e.g. by Chaos Mesh), then checks the run.
//!
//! krusty-chaos --ingress a:p,b:p,c:p --recovery a:p,b:p,c:p --feed 0.0.0.0:p
//!     [--rate 300] [--publishers 2] [--secs 60] [--settle 60] [--stream 1]
//!
//! Sends for `--secs`, then stops sending and waits up to `--settle` seconds
//! for every message to be answered and the feed to hold everything
//! accepted (the faults must be over by then), then runs the checks.
//! Prints one `RESULT ok …` or `RESULT FAIL …` line; exits 0 or 1.

use krusty_chaos::{Workload, WorkloadConfig};
use std::net::SocketAddrV4;
use std::process::exit;
use std::time::{Duration, Instant};

fn fail(msg: impl std::fmt::Display) -> ! {
    println!("RESULT FAIL {msg}");
    exit(1)
}

fn addrs(v: &str) -> Vec<SocketAddrV4> {
    v.split(',')
        .map(|a| {
            a.trim()
                .parse()
                .unwrap_or_else(|_| fail(format!("bad address {a:?}")))
        })
        .collect()
}

fn main() {
    let mut ingress = Vec::new();
    let mut recovery = Vec::new();
    let mut feed: Option<SocketAddrV4> = None;
    let (mut rate, mut publishers, mut secs, mut settle, mut stream) =
        (300u64, 2u32, 60u64, 60u64, 1u64);
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut it = args.iter();
    while let Some(a) = it.next() {
        let v = it
            .next()
            .unwrap_or_else(|| fail(format!("{a} needs a value")));
        let num = |v: &str| {
            v.parse::<u64>()
                .unwrap_or_else(|_| fail(format!("{a}: a number")))
        };
        match a.as_str() {
            "--ingress" => ingress = addrs(v),
            "--recovery" => recovery = addrs(v),
            "--feed" => feed = Some(v.parse().unwrap_or_else(|_| fail("--feed ip:port"))),
            "--rate" => rate = num(v),
            "--publishers" => publishers = num(v) as u32,
            "--secs" => secs = num(v),
            "--settle" => settle = num(v),
            "--stream" => stream = num(v),
            _ => fail(format!("unknown argument {a}")),
        }
    }
    if ingress.is_empty() || ingress.len() != recovery.len() {
        fail("--ingress and --recovery: one address per node, in node id order");
    }
    let feed = feed.unwrap_or_else(|| fail("--feed ip:port"));
    let mut w = Workload::new(WorkloadConfig {
        ingress,
        recovery,
        feed,
        stream_id: stream,
        publishers,
        rate,
    })
    .unwrap_or_else(|e| fail(e));
    println!("sending: {publishers} publishers, {rate} msg/s each, {secs} s");
    let start = Instant::now();
    let mut last_report = Instant::now();
    while start.elapsed() < Duration::from_secs(secs) {
        w.step().unwrap_or_else(|e| fail(e));
        if last_report.elapsed() >= Duration::from_secs(5) {
            last_report = Instant::now();
            println!(
                "t={:.0}s feed {} accepted top {} in flight {:?}",
                start.elapsed().as_secs_f64(),
                w.feed.len(),
                w.top_accepted(),
                w.in_flight()
            );
        }
        std::thread::sleep(Duration::from_micros(200));
    }
    w.stop_sending();
    let stopped = Instant::now();
    println!("stopped sending; in flight {:?}", w.in_flight());
    while !w.settled() {
        if stopped.elapsed() > Duration::from_secs(settle) {
            fail(format!(
                "liveness: {settle} s after sending stopped, in flight {:?}, feed at {} of {}; streams: {:?}",
                w.in_flight(),
                w.feed.len(),
                w.top_accepted(),
                w.divergence()
            ));
        }
        w.step().unwrap_or_else(|e| fail(e));
        std::thread::sleep(Duration::from_micros(200));
    }
    println!(
        "settled {:.1} s after sending stopped",
        stopped.elapsed().as_secs_f64()
    );
    w.linger(Duration::from_millis(500))
        .unwrap_or_else(|e| fail(e));
    match w.check() {
        Ok(s) => println!(
            "RESULT ok {} messages, publisher restarts {:?}",
            s.messages, s.restarts
        ),
        Err(e) => fail(e),
    }
}
