use super::Group;
use anyhow::{bail, Result};
use hdrhistogram::Histogram;
use rustls::{ClientConnection, HandshakeKind};
use serde_json::{json, Map, Value};
use std::{
    collections::BTreeMap,
    sync::{Mutex, OnceLock},
    time::Instant,
};

const SCALE: u64 = 1_000_000;
const WINDOW: u64 = 60;
struct Percentile {
    label: String,
    millionths: u64,
}
impl Percentile {
    fn parse(s: &str) -> Result<Self> {
        let (whole, frac) = s.split_once('.').unwrap_or((s, ""));
        if whole.is_empty()
            || frac.len() > 6
            || !whole
                .bytes()
                .chain(frac.bytes())
                .all(|b| b.is_ascii_digit())
        {
            bail!("invalid TLS percentile {s}");
        }
        let whole: u64 = whole.parse()?;
        if whole > 100 {
            bail!("percentile exceeds 100");
        }
        let millionths = whole * SCALE + format!("{frac:0<6}").parse::<u64>()?;
        if millionths > 100 * SCALE {
            bail!("percentile exceeds 100");
        }
        Ok(Self {
            label: format!("p{s}"),
            millionths,
        })
    }
    fn required(&self) -> u64 {
        if self.millionths == 100 * SCALE {
            1
        } else {
            (100 * SCALE).div_ceil(100 * SCALE - self.millionths)
        }
    }
}

struct Row {
    hist: Histogram<u64>,
    max: u64,
    full: u64,
    resumed: u64,
    unknown: u64,
    failed: u64,
    unfinished: u64,
}
impl Row {
    fn new() -> Self {
        Self {
            hist: Histogram::new(3).unwrap(),
            max: 0,
            full: 0,
            resumed: 0,
            unknown: 0,
            failed: 0,
            unfinished: 0,
        }
    }
    fn add(&mut self, outcome: &Outcome, us: u64) {
        match outcome {
            Outcome::Failure => {
                self.failed += 1;
                return;
            }
            Outcome::Unfinished => {
                self.unfinished += 1;
                return;
            }
            Outcome::Success(kind, _) => match kind {
                Some(HandshakeKind::Resumed) => self.resumed += 1,
                Some(HandshakeKind::Full | HandshakeKind::FullWithHelloRetryRequest) => {
                    self.full += 1
                }
                _ => self.unknown += 1,
            },
        }
        self.hist.record(us).expect("auto-resizing TLS histogram");
        self.max = self.max.max(us);
    }
    fn json(&self, ps: &[Percentile]) -> Value {
        let n = self.hist.len();
        let percentiles: Map<_, _> = ps
            .iter()
            .map(|p| {
                (
                    p.label.clone(),
                    if n >= p.required() {
                        json!(self
                            .hist
                            .value_at_percentile(p.millionths as f64 / SCALE as f64))
                    } else {
                        Value::Null
                    },
                )
            })
            .collect();
        json!({"observations":n,"max_us":(n>0).then_some(self.max),"percentiles_us":percentiles,"full":self.full,"resumed":self.resumed,"unknown_session":self.unknown,"failed":self.failed,"unfinished":self.unfinished})
    }
    fn count(&self) -> u64 {
        self.hist.len() + self.failed + self.unfinished
    }
}
struct Measurements {
    start: Instant,
    provider: &'static str,
    requested: Option<Group>,
    percentiles: Vec<Percentile>,
    total: Row,
    seconds: BTreeMap<u64, Row>,
    omitted: u64,
    first: Option<Value>,
}
static STATS: OnceLock<Mutex<Measurements>> = OnceLock::new();
pub(super) fn initialize(provider: &'static str, requested: Option<Group>, ps: &str) -> Result<()> {
    let percentiles = ps
        .split(',')
        .filter(|s| !s.is_empty())
        .map(Percentile::parse)
        .collect::<Result<Vec<_>>>()?;
    let data = Measurements {
        start: Instant::now(),
        provider,
        requested,
        percentiles,
        total: Row::new(),
        seconds: BTreeMap::new(),
        omitted: 0,
        first: None,
    };
    STATS
        .set(Mutex::new(data))
        .map_err(|_| anyhow::anyhow!("TLS statistics already initialized"))
}
enum Outcome {
    Success(Option<HandshakeKind>, Value),
    Failure,
    Unfinished,
}
pub(super) struct Attempt(Option<Instant>);
impl Attempt {
    pub fn new(start: Instant) -> Self {
        Self(Some(start))
    }
    pub fn finish(&mut self, conn: Option<&ClientConnection>) {
        let end = Instant::now();
        let outcome = match conn {
            Some(c) => Outcome::Success(
                c.handshake_kind(),
                json!({
                    "protocol":c.protocol_version().map(|v|format!("{v:?}")),
                    "cipher_suite":c.negotiated_cipher_suite().map(|s|format!("{:?}",s.suite())),
                    "group":c.negotiated_key_exchange_group().map(|g|format!("{:?}",g.name()))
                }),
            ),
            None => Outcome::Failure,
        };
        self.record(end, outcome);
    }
    fn record(&mut self, end: Instant, outcome: Outcome) {
        let Some(start) = self.0.take() else { return };
        let Some(lock) = STATS.get() else { return };
        let mut s = lock.lock().unwrap();
        let us = (end - start).as_micros().min(u64::MAX as u128) as u64;
        let second = end.duration_since(s.start).as_secs();
        s.total.add(&outcome, us);
        let newest = second.max(s.seconds.last_key_value().map_or(0, |(t, _)| *t));
        let cutoff = newest.saturating_sub(WINDOW - 1);
        while s
            .seconds
            .first_key_value()
            .is_some_and(|(t, _)| *t < cutoff)
        {
            s.omitted += s.seconds.pop_first().unwrap().1.count();
        }
        if second < cutoff {
            s.omitted += 1;
        } else {
            s.seconds
                .entry(second)
                .or_insert_with(Row::new)
                .add(&outcome, us);
        }
        if let Outcome::Success(_, meta) = outcome {
            s.first.get_or_insert(meta);
        }
    }
}
impl Drop for Attempt {
    fn drop(&mut self) {
        if self.0.is_some() {
            self.record(Instant::now(), Outcome::Unfinished);
        }
    }
}
pub fn snapshot() -> Option<Value> {
    let s = STATS.get()?.lock().unwrap();
    let seconds: Vec<_> = s
        .seconds
        .iter()
        .map(|(sec, r)| {
            let mut v = r.json(&s.percentiles);
            v["elapsed_second"] = json!(sec);
            v
        })
        .collect();
    let requested = s.requested.map(|group| match group {
        Group::X25519 => "X25519",
        Group::Hybrid => "X25519MLKEM768",
    });
    let provider_version = if s.provider == "aws-lc-rs" {
        env!("BENCH_AWS_LC")
    } else {
        env!("BENCH_RING")
    };
    Some(json!({
        "provider": s.provider, "provider_version": provider_version,
        "rustls_version": env!("BENCH_RUSTLS"), "redis_client_version": env!("BENCH_REDIS_CLIENT"),
        "toolchain": env!("BENCH_RUSTC"), "architecture": std::env::consts::ARCH,
        "requested_group": requested, "first_negotiated": s.first, "handshakes": s.total.json(&s.percentiles),
        "seconds": seconds, "omitted_outcomes": s.omitted, "reconnect_classification": "unavailable"
    }))
}
pub(super) fn print(mut out: impl std::io::Write) -> std::io::Result<()> {
    if let Some(data) = snapshot() {
        let h = &data["handshakes"];
        writeln!(
            out,
            "TLS handshakes: {} full, {} resumed, {} failed, {} unfinished",
            h["full"], h["resumed"], h["failed"], h["unfinished"]
        )?;
        print_row(&mut out, "TLS handshake latency", h)?;
        if let Some(seconds) = data["seconds"].as_array() {
            for row in seconds {
                print_row(
                    &mut out,
                    &format!("TLS handshake s={}", row["elapsed_second"]),
                    row,
                )?;
            }
        }
        writeln!(
            out,
            "TLS provider: {}; first negotiated: {}",
            data["provider"].as_str().unwrap(),
            data["first_negotiated"]
        )?;
    }
    Ok(())
}
fn print_row(out: &mut impl std::io::Write, label: &str, h: &Value) -> std::io::Result<()> {
    let percentiles = h["percentiles_us"]
        .as_object()
        .unwrap()
        .iter()
        .map(|(p, v)| format!("{p} {}", display(v)))
        .collect::<Vec<_>>()
        .join(", ");
    writeln!(
        out,
        "{label} (us): {percentiles}, max {} ({} observations)",
        display(&h["max_us"]),
        h["observations"]
    )
}
fn display(v: &Value) -> String {
    v.as_u64().map_or_else(|| "N/A".into(), |n| n.to_string())
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn tail_thresholds() {
        for (p, n) in [
            ("50", 2),
            ("99", 100),
            ("99.9", 1000),
            ("99.9999", 1000000),
            ("100", 1),
        ] {
            assert_eq!(Percentile::parse(p).unwrap().required(), n);
        }
    }
}
