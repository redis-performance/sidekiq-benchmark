# sidekiq-benchmark

[![CI](https://github.com/redis-performance/sidekiq-benchmark/actions/workflows/ci.yml/badge.svg)](https://github.com/redis-performance/sidekiq-benchmark/actions/workflows/ci.yml)
[![Docker Pulls](https://img.shields.io/docker/pulls/redis/sidekiq-benchmark)](https://hub.docker.com/r/redis/sidekiq-benchmark)
[![Docker Image Size](https://img.shields.io/docker/image-size/redis/sidekiq-benchmark/latest)](https://hub.docker.com/r/redis/sidekiq-benchmark)
[![Docker Platforms](https://img.shields.io/badge/platform-linux%2Famd64%20%7C%20linux%2Farm64-blue)](https://hub.docker.com/r/redis/sidekiq-benchmark)

A Sidekiq protocol load benchmark written in Rust. Measures job throughput and
full latency spectrum (p50→p99.99) against any Redis endpoint.

## Why Rust?

| | Ruby `bin/sidekiqload` | This tool |
|---|---|---|
| GIL | Yes — limits true concurrency | No — tokio async tasks, no GIL |
| Throughput ceiling | Peaks at ~5 threads | Scales to 200+ workers |
| Latency recording | None | HDRHistogram per job (p50→p99.99) |
| Per-second time series | None | throughput + latency percentiles + errors |
| Multi-queue | No | `--num-queues N` (round-robin distribution) |
| Dependency | Sidekiq gem + Ruby | Single static binary |

## Protocol compatibility

Uses a [forked rusty-sidekiq](https://github.com/redis-performance/sidekiq-rs)
for the full Sidekiq worker protocol. Workers dequeue jobs via **BRPOP** (same
as production OSS Sidekiq). Job JSON format matches Ruby Sidekiq exactly.
Process heartbeat entries in the `processes` set are cleaned up on graceful
shutdown.

## Quick start

### Docker Hub

> **Memory:** the default run pre-fills 500,000 jobs (~206 B each at the
> default `--payload-size 6`) → **~98 MB** peak Redis memory before workers
> drain the queue. Memory scales with `--payload-size` (~200 B envelope +
> payload bytes per job) — a run with `--payload-size 3800` (~4 KB jobs) at
> the same job count would be ~20x that. Use `--jobs 50000` (~10 MB at
> defaults) for a quick local smoke test.

```bash
# Run against local Redis (default: db 13, 500k jobs, workers 10/50/100/200)
docker run --rm --network host redis/sidekiq-benchmark

# Lighter local run (~14 MB Redis memory)
docker run --rm --network host redis/sidekiq-benchmark \
  --workers 10,50 --jobs 50000

# Custom settings
docker run --rm --network host redis/sidekiq-benchmark \
  --url redis://127.0.0.1:6379/0 \
  --workers 10,50,100 \
  --jobs 100000 \
  --num-queues 4

# Point at a remote Redis
docker run --rm redis/sidekiq-benchmark \
  --url redis://myhost:6379/0 \
  --workers 50,100,200 \
  --jobs 500000 \
  --output -
```

### docker compose (Redis included)

```bash
# Start Redis + run benchmark
docker compose run --rm bench

# Use a different Redis image
REDIS_IMAGE=redis:7.4 docker compose run --rm bench  # override to a different version

# Point at an external Redis
REDIS_URL=redis://myhost:6379/0 docker compose run --rm bench
```

### Install from GitHub Release

Static Linux binaries are attached to every
[GitHub Release](https://github.com/redis-performance/sidekiq-benchmark/releases)
— no Rust toolchain required.

```bash
# Linux x86_64
curl -LO https://github.com/redis-performance/sidekiq-benchmark/releases/download/v0.1.0/sidekiq-bench-x86_64-unknown-linux-gnu.tar.gz
tar xzf sidekiq-bench-x86_64-unknown-linux-gnu.tar.gz
./sidekiq-bench-x86_64-unknown-linux-gnu/sidekiq-bench --help

# Linux aarch64 (arm64)
curl -LO https://github.com/redis-performance/sidekiq-benchmark/releases/download/v0.1.0/sidekiq-bench-aarch64-unknown-linux-gnu.tar.gz
tar xzf sidekiq-bench-aarch64-unknown-linux-gnu.tar.gz
./sidekiq-bench-aarch64-unknown-linux-gnu/sidekiq-bench --help
```

Each tarball ships with `LICENSE` + `README.md`, and has a companion
`.sha256` checksum file:

```bash
curl -LO https://github.com/redis-performance/sidekiq-benchmark/releases/download/v0.1.0/sidekiq-bench-x86_64-unknown-linux-gnu.tar.gz.sha256
sha256sum -c sidekiq-bench-x86_64-unknown-linux-gnu.tar.gz.sha256
```

Then run it directly, or move the binary onto your `$PATH`:

```bash
./sidekiq-bench-x86_64-unknown-linux-gnu/sidekiq-bench --workers 10,50,100,200 --jobs 500000
```

### From source

```bash
cargo build --release
./target/release/sidekiq-bench --workers 5 --jobs 10000
```

## CLI flags

| Flag | Env | Default | Notes |
|---|---|---|---|
| `--url` | `REDIS_URL` | `redis://127.0.0.1:6379/13` | Full Redis URL |
| `--host` | — | — | Override host component of URL |
| `--port` | — | — | Override port component of URL |
| `--password` | `REDIS_PASSWORD` | — | Auth (prefer env var — CLI exposes it in `ps`) |
| `--tls` | `REDIS_TLS` | false | Enable TLS (`rediss://`) |
| `--insecure` | `REDIS_TLS_INSECURE` | false | Skip TLS certificate verification (only meaningful with `--tls`). Required to connect to self-signed/private-CA servers — see [TLS caveats](#tls-caveats) below |
| `--db` | — | `13` | Database number (matches Ruby sidekiqload safety default) |
| `--workers` | — | `10,50,100,200` | Comma-separated concurrency levels — one trial each |
| `--jobs` | — | `500000` | Total jobs per trial |
| `--warmup-jobs` | — | `0` | Warmup pass before each trial (0 = skip) |
| `--queue` | — | `default` | Base Sidekiq queue name |
| `--num-queues` | — | `1` | Number of queues (jobs distributed round-robin); names are `<queue>_0…<queue>_{N-1}` when N > 1 |
| `--payload-size` | — | `6` | ASCII filler bytes in each job's `args[0]`. Default `6` matches the historical `"string"` placeholder length (~200 B serialized job). Envelope is ~200 B, so use `~800` for ~1 KB jobs; `~3800` for ~4 KB. |
| `--latency-percentiles` | — | `p50,p90,p99,p999,max` | Per-second latency series to record; supports `p50`, `p75`, `p90`, `p95`, `p99`, `p999`, `p9999`, `max`, `mean` |
| `--tag` | — | from Redis `INFO` | Label for output filename and JSON |
| `--output` | — | `sidekiq_bench_<tag>.json` | JSON output path; `-` for stdout |
| `--timeout` | — | `300` | Per-trial timeout in seconds |
| `--quiet` | — | false | Suppress per-second progress dots |
| `--allow-flushdb` | `SIDEKIQ_BENCH_ALLOW_FLUSHDB` | false | FLUSHDB before each trial (default: DEL only the queue keys — safe on shared Redis) |

Equivalent to Ruby's `THREADS=N ITER=500 COUNT=1000 bin/sidekiqload`:
```bash
sidekiq-bench --workers N --jobs 500000
```

### TLS caveats

`--tls` upgrades the connection to `rediss://` and verifies the server's certificate
against the bundled Mozilla root CAs (via `tls-rustls-webpki-roots`). That means it
**cannot connect** to a server presenting a self-signed or private-CA certificate —
the normal case for test/staging/ephemeral benchmark deployments — and fails with a
certificate verification error.

For those endpoints, pass `--insecure` (or set `REDIS_TLS_INSECURE=true`) alongside
`--tls` to skip certificate verification:

```bash
sidekiq-bench --tls --insecure --host my-staging-redis --port 6380
```

Note that `REDIS_TLS_INSECURE` (like `REDIS_TLS`) is parsed by clap's boolean env
handling, which only accepts the literal strings `true`/`false` — `REDIS_TLS_INSECURE=1`
or `=0` is a parse error that aborts the binary before it connects, not a silent
enable/disable.

Also note that the redis-rs crate's documented `rediss://host:port/#insecure` URL
fragment does nothing unless the crate is built with its `tls-rustls-insecure` Cargo
feature — this repo enables it, but if you're vendoring or forking, make sure that
feature stays on. Without it, the fragment is NOT silently ignored — verified directly
against redis-1.5.0's source, `--insecure`/`#insecure` fails the connection outright
with an explicit "Cannot create insecure client without tls-rustls-insecure feature"
error. Never use `--insecure` against a production endpoint whose identity you
actually need to authenticate.

### Multi-queue mode

Dragonfly's `--shard_round_robin_prefix` + `--singlehop_blocking=true` flags
unlock parallel BRPOP dispatch across multiple queues. To replicate the
Dragonfly blog benchmark scenario:

```bash
# Single queue — Redis ceiling ~140k jobs/s
sidekiq-bench --workers 100 --jobs 500000 --num-queues 1

# 8 queues — shows Dragonfly scaling to 488k jobs/s vs Redis staying flat
sidekiq-bench --workers 100 --jobs 500000 --num-queues 8
```

## Output

**Console:**
```
=== sidekiq-bench — redis-8.0 ===
    redis://127.0.0.1:6379/13  jobs=500,000  queues=default

  [  10 workers] ........  11,062 jobs/s  p50=450 µs  p99=2.3 ms  p99.9=5.6 ms  max=45 ms
  [  50 workers] ........  18,341 jobs/s  p50=2.1 ms  p99=8.4 ms  p99.9=12 ms   max=34 ms

--- Summary ---
+---------+--------+--------+--------+---------+---------+--------+
| Workers | jobs/s | p50    | p99    | p99.9   | max     | errors |
+---------+--------+--------+--------+---------+---------+--------+
|      10 | 11,062 | 450 µs | 2.3 ms | 5.6 ms  | 45 ms   | 0      |
|      50 | 18,341 | 2.1 ms | 8.4 ms | 12 ms   | 34 ms   | 0      |
+---------+--------+--------+--------+---------+---------+--------+
Results saved → sidekiq_bench_redis-8.0.json
```

Progress shows `.` per second, or `[e:N]` when errors occur in that window so
nothing is silently swallowed.

**JSON** (`sidekiq_bench_<tag>.json`):

```json
{
  "tag": "redis-8.0",
  "timestamp": "2026-05-22T01:30:00Z",
  "config": {
    "url": "redis://127.0.0.1:6379/13",
    "workers": [10, 50, 100, 200],
    "jobs_per_trial": 500000,
    "queues": ["default"],
    "warmup_jobs": 0
  },
  "results": [{
    "workers": 10,
    "total_jobs": 500000,
    "duration_s": 45.21,
    "jobs_per_sec": 11062.3,
    "timed_out": false,
    "throughput_per_sec": [11200, 11050, 10980],
    "errors_per_sec":     [0, 0, 0],
    "latency_per_sec_us": {
      "p50":  [440, 455, 448],
      "p90":  [820, 835, 810],
      "p99":  [2280, 2350, 2290],
      "p999": [5500, 5700, 5600],
      "max":  [44000, 46000, 43000]
    },
    "latency_us": {
      "p50": 450, "p75": 620, "p90": 810,
      "p95": 850, "p99": 2300, "p99_9": 5600,
      "p99_99": 12000, "max": 45000,
      "mean": 512.3, "total_count": 500000
    },
    "errors": 0
  }]
}
```

All latency values are in **microseconds**. `latency_per_sec_us` contains one
value per elapsed second of the trial, making it easy to plot latency stability
over time or spot degradation as the queue drains.

> **Note on latency:** the benchmark pre-fills the queue then starts workers.
> Latency = time a job spends in the queue until dequeued (wall-clock, same
> host as producer). Workers dequeue via **BRPOP** (OSS Sidekiq protocol).

> **Password safety:** passwords passed via `--password` are visible in `ps aux`.
> Prefer the `REDIS_PASSWORD` environment variable. Passwords are redacted
> (`****`) in all output and JSON.

## Safety notes

### Default database: 13

The default Redis database is **13**, matching Ruby's `bin/sidekiqload`. This
avoids colliding with application data (which typically lives in db 0) and
makes `--allow-flushdb` safe by default. Always confirm the target db before
running against a shared Redis.

### Shared / production Redis

Do **not** run this benchmark against a production Redis instance. The
benchmark pre-fills the queue with hundreds of thousands of jobs and
(optionally) flushes the entire database. Use a dedicated benchmark instance
or an isolated database number.

### Intentionally omitted Sidekiq metric keys

Ruby Sidekiq 8 middleware writes housekeeping keys (`stat:processed`,
`stat:failed`, `j|*` job detail hashes, `h|*` history hashes) as a side-effect
of normal operation. This benchmark measures **queue mechanics in isolation** —
enqueue throughput and BRPOP latency — so those keys are intentionally omitted.

## Building

Requires Rust stable (1.75+).

```bash
cargo build --release
cargo test
cargo clippy -- -D warnings
```

## Docker image

Multi-platform image (`linux/amd64`, `linux/arm64`) published to
[`redis/sidekiq-benchmark`](https://hub.docker.com/r/redis/sidekiq-benchmark)
on every push to `main`. Tagged `latest` on main; semver tags (`1.0.0`,
`1.0`) on `v*` git tags.

```bash
# Pull and run
docker pull redis/sidekiq-benchmark
docker run --rm --network host redis/sidekiq-benchmark --workers 10 --jobs 50000

# Build locally
docker build -t sidekiq-bench .
docker run --rm sidekiq-bench --url redis://host:6379/0 --workers 10 --jobs 50000
```

## License

Apache-2.0

## Classical and hybrid TLS handshake measurements

Release and Docker builds include both ring and AWS-LC. Ordinary TLS continues to use ring. With an explicit group the binary uses AWS-LC for both sides of the comparison. Use `--tls-provider ring` or `--tls-provider aws-lc` to select a provider explicitly. Build the same configuration locally with `cargo build --release --locked --features pq-tls`. A default Cargo build contains only ring and rejects the hybrid group. Every TLS run automatically records handshake statistics.

For two matched runs against **an existing TLS endpoint** that supports both groups, choose a disposable queue/database and set the trusted CA and TLS URL. These commands enqueue and consume real jobs. Keep the queue size, worker count, host, verified certificate and server configuration fixed.

```sh
export REDIS_URL=rediss://redis.example.com:6380/13
ca=/path/to/redis-ca.pem
for group in X25519 X25519MLKEM768; do
    ./target/release/sidekiq-bench --url "$REDIS_URL" --tls-ca "$ca" --tls-groups "$group" \
        --queue tls-benchmark --workers 4 --jobs 10000 --output "run-$group.json"
done
```

A single group forces TLS 1.3 and `TLS_AES_128_GCM_SHA256`. For controlled mismatch tests, restrict the endpoint to one group and request the other. The process verifies the hostname and certificate chain when a private CA is supplied. Queue job counts and task latencies keep their existing meanings.

The summary reports successful, resumed and failed physical handshakes, sample counts, raw maxima and HDR percentiles in microseconds. The timer starts after TCP connection and stops when the TLS handshake completes, before Redis authentication and queue setup. Successful handshakes supply the latency samples. Replacements opened by pools and queue libraries go through the same timer. The transport lacks logical worker/connection identity, so the JSON marks reconnect classification unavailable.

The TLS summary follows `--latency-percentiles` for percentile columns. To request other TLS percentiles use, for example, `--tls-percentiles 50,99,99.9,99.99`. A p99.9 value needs at least 1,000 successful handshakes. Under-sampled values print as `N/A` and appear as `null` in JSON. The observation threshold indicates empirical tail resolution. It does not imply statistical confidence. `tls.handshakes` covers the process and `tls.seconds` keeps sparse one-second samples from the most recent 60 seconds with respect to the last handshake outcome. `tls.omitted_outcomes` counts earlier samples and failures that have fallen outside that window. The first successful handshake supplies the observed protocol, cipher suite and group. Compare those fields with the requested group and record the server version, certificate algorithm, topology and CPU alongside the JSON.
