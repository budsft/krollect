# Logging performance and Docker verification

Measured on 2026-09-27, Linux x86_64, Rust 1.98.1 release profile, Docker Engine
29.8.1. These are local measurements, not capacity guarantees or SSD endurance
measurements. The production Dockerfile uses Rust 1.88; compiler and hardware
changes may change performance.

## Method

Built the original server from an isolated source snapshot, then the changed
server with the same Cargo.lock, compiler, release profile, and runtime image.
Each run used a disposable container with a fresh temporary database/assets,
Docker's local driver (10m × 3 files), and a 1m non-blocking buffer. The live
combined deployment was not changed. A Python standard-library HTTP client
used persistent connections and consumed response bodies.

Seeded one Steam game (480) with a 60-second session. The workload cycled equally
between an authenticated game-summary GET, an authenticated duplicate upload
of that session, and an unauthenticated GET rejected with 401. Every response
was checked. Rate-controlled phases ran for 15 seconds each at 1 and 10
requests/second; saturation used eight concurrent clients for five seconds.
Repeated the comparison, including an additional candidate run after fixing
middleware timing. The table shows the final candidate run against the latest
baseline. A subsequent redaction-only change removed the achievement key from
image diagnostics; this workload does not resolve images.

CPU is percentage of one logical core, from cgroup CPU usage for the server
and /proc CPU time for dockerd. Docker CPU covers the whole daemon and can
include unrelated host activity; its small low-traffic values are coarse.
Memory is server cgroup memory.current, including charged file cache, rather
than pure heap/RSS. The separate Docker logging buffer is not included.
Log volume was captured through docker logs --follow, including normal log
formatting but excluding Docker's storage format, compression, and device write
amplification. The observer itself creates additional host I/O during these tests.

## Results

| Mode | Requests/s | Server CPU % | Docker CPU % | Memory MiB | Median ms | p95 ms | Log bytes/request |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| baseline | 1 | 0.043 | 0.067 | 1.87 | 0.858 | 1.497 | 0.0 |
| baseline | 10 | 0.313 | 0.000 | 2.11 | 0.624 | 1.257 | 0.0 |
| baseline | 8,146 (saturation) | 139.002 | 0.200 | 8.10 | 0.662 | 2.412 | 0.0 |
| info | 1 | 0.047 | 0.067 | 1.91 | 0.861 | 1.494 | 337.3 |
| info | 10 | 0.363 | 0.333 | 2.17 | 0.667 | 1.221 | 336.6 |
| info | 7,072 (saturation) | 139.403 | 51.569 | 8.23 | 0.567 | 2.957 | 336.5 |
| debug | 1 | 0.047 | 0.133 | 1.87 | 0.904 | 1.153 | 648.3 |
| debug | 10 | 0.442 | 0.400 | 2.18 | 0.774 | 1.429 | 649.1 |
| debug | 6,451 (saturation) | 134.992 | 77.961 | 8.64 | 0.572 | 3.324 | 648.9 |

At 10 requests/second, normal logging added about 0.05 percentage points of
server CPU and 0.33 points of Docker CPU in this run. Median latency increased
by about 0.04 ms; p95 was effectively unchanged within measurement noise.
Debug mode added about 0.13 points of server CPU and 0.40 points of Docker CPU.
There was no substantial memory increase in this workload. Small memory and
latency differences should not be interpreted as improvements or regressions
without longer statistical measurements.

At saturation, normal throughput fell about 13% and debug throughput about 21%.
Docker log handling consumed about half a core in normal mode and three-quarters
of a core in debug mode. The initial comparisons also showed a noticeable
saturation penalty. Logging is inexpensive at modest traffic, but continuous
high-volume diagnostics have meaningful CPU and I/O costs. Saturation includes
load-client and Docker overhead; it is not a production throughput forecast.

## Retention and cumulative writes

Using rounded measured output (337 bytes/request for normal logging, 650 for
debug), the raw-text estimates are:

| Mode | Traffic | Log text/day | Approximate history at 30 MB |
| --- | ---: | ---: | ---: |
| Normal | 1 request/s | 29 MB | 24.7 hours |
| Normal | 10 requests/s | 291 MB | 2.5 hours |
| Debug | 1 request/s | 56 MB | 12.8 hours |
| Debug | 10 requests/s | 562 MB | 1.3 hours |

Actual files rotate on size, not time; newest partial files and compression
change the retained byte count. These estimates apply to the measured mix.
Catalogs, image-provider retries, and differently sized identifiers can produce
more or fewer bytes. The short saturation run emitted roughly 2.4 MB/s in
normal mode and 4.2 MB/s in debug mode. If sustained all day, those rates would
produce about 206 GB and 362 GB of raw log text respectively. Rotation limits
stored history, not cumulative writes. An error or request loop can therefore
cause substantial SSD writes despite a small retention limit.

No physical SSD wear, TBW, or host-device writes were measured. Docker's
compression may reduce storage; filesystem/device write amplification and
Docker metadata can increase physical writes. Keep normal mode for ordinary
operation, use debug temporarily, and use krollect=warn when routine successful
requests are too noisy. Repeated warnings/errors remain visible at that setting.
Individual events are intentionally not sampled or rate-limited.

## Other verification

- Two-second idle windows in each container showed no new logs and unchanged
  hashes for all database/WAL/asset files. Logging instrumentation performs no
  database or asset writes; existing ingestion durability remains unchanged.
- Captured completion counts exactly matched all warmup/workload requests in
  both final candidate modes. No dropped request logs were observed in these
  tests; Docker can still discard events when the non-blocking buffer fills.
- Both candidate containers logged SIGTERM initiation and shutdown completion
  before exiting under docker stop with a five-second grace period. Logs were
  available through docker logs and contained no ANSI escapes or test tokens.
- A disposable rotation test emitted 40 MiB of bounded synthetic lines using
  the exact Compose policy. docker logs retained about 23 MB, excluded the first
  marker, retained the final marker, and the container exited successfully.
  This confirms size rotation; it does not guarantee lossless delivery.
- Tests cover concurrent request correlation, request/operation fields,
  INFO/DEBUG health filtering, body-limit/unknown-route/error handling, timeout
  and database-busy codes, secrets and control-character redaction, queued
  concurrency duration, and deterministic image fallback/backoff/background
  diagnostics against a local fixture.

Longer runs, a real client traffic mix, very large catalogs, provider outages,
and slow/full host storage were not benchmarked. The non-blocking policy
trades guaranteed log delivery for application responsiveness under log pressure.
