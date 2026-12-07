<img src="assets/krollect.svg" alt="" width="96" height="96">

# Krollect

Krollect is the authoritative, low-resource server for Krotrek play sessions,
achievement observations, localized achievement catalogs, and cached
achievement images. Krotrek uploads durable observations; Krollect owns the
canonical server record and exposes authenticated read APIs for future
consumers such as Kronoir.

The old Kronoir game-sync endpoint is intentionally not implemented. Krotrek
should be configured with a Krollect base URL and `/api/v1` routes.

## Storage choice

Krollect v1 uses SQLite in WAL mode with foreign keys, `synchronous=FULL`, a
five-second busy timeout, and one application-level writer permit. This keeps
the deployment to one small binary and one local database while allowing
concurrent authenticated reads. PostgreSQL is the right future migration when
there are multiple Krollect replicas, several independent writers, managed
replication/HA, or sustained write contention; it is otherwise an unnecessary
process and operational cost for this single-owner deployment.

## Run locally

```sh
export KROLLECT_DATABASE_URL=sqlite://./data/krollect.db
export KROLLECT_ASSET_DIR=./data/assets
export KROLLECT_INGEST_TOKEN_SHA256="$(printf '%s' 'replace-with-a-long-random-token' | sha256sum | cut -d' ' -f1)"
export KROLLECT_READ_TOKEN_SHA256="$(printf '%s' 'replace-with-a-read-token' | sha256sum | cut -d' ' -f1)"
cargo run --release
```

The defaults bind to `127.0.0.1:8787`. Set `KROLLECT_BIND_ADDR` to a private
interface only when TLS is terminated by a trusted reverse proxy. Each token
variable accepts a comma-separated list of SHA-256 fingerprints. Tokens are
never logged or stored in plaintext. The `KROLLECT_ADMIN_TOKEN_SHA256` scope
is a superset of ingest and read.

## API

The checked-in [OpenAPI document](openapi.json) is also served at
`/openapi.json`. Public health endpoints are `/health/live` and
`/health/ready`; every `/api/v1` endpoint requires a scoped bearer token.

- `POST /api/v1/sync/progress` accepts at most 100 sessions and 100
  achievements. Session UUIDs are idempotent and conflicting UUID reuse rolls
  back the complete batch. Achievement observations retain the earliest known
  unlock timestamp; null never erases a known timestamp.
- `PUT /api/v1/games/{source}/{sourceGameId}/catalogs/{language}` stores a
  normalized catalog. Catalog revisions are assigned by Krollect from the
  provider, fetched time, and canonical content digest. `complete` snapshots
  may remove absent definitions only for that provider; `partial` and
  `degraded` snapshots merge additively. Every accepted snapshot advances the
  stored `fetchedAt`, and an older snapshot is rejected with `409
  stale_catalog`, so a complete snapshot that arrives after a newer partial
  one must be re-fetched rather than overwriting newer data. Response
  `missingAssetHashes` is the upload negotiation list; it reports referenced
  assets that are unregistered or whose stored file is missing or the wrong
  size.
- `POST /api/v1/assets/missing` reconciles a bounded hash list.
- `PUT/GET /api/v1/assets/{sha256}` validates image magic bytes, MIME, size,
  and SHA-256 before atomically publishing content-addressed files. Catalogs
  remain useful when referenced bytes are temporarily unavailable.
- Authenticated reads provide paginated game summaries and sessions, plus
  localized game progress and achievement metadata/status.
- `GET /api/v1/games/{source}/{sourceGameId}/achievements` pages unlocked and
  locked achievements independently with a bounded limit and opaque cursor.
- `GET /api/v1/games/{source}/{sourceGameId}/achievement-image` streams a
  validated image without storing it, rebuilding Steam CDN URLs and refreshing
  provider metadata when a retained source stops working. Provider results are
  kept in a resolver-owned table, so catalog definitions always hold what
  clients uploaded. Each request spends at most about 5 seconds per pass on
  CDN candidates and 8 seconds on a metadata refresh; failed CDN URLs are
  skipped for a minute, failed refreshes back off for an hour, and metadata
  checked within ten minutes is not fetched again.
- `POST /api/v1/games/summaries` returns up to 100 requested game summaries in
  caller order, omitting unknown games. It is intended for bounded shelf views
  that must avoid one request per game.

Bearer scheme names are case-insensitive. Oversized bodies return `413` with
the standard JSON error envelope.

Wire timestamps are RFC3339; numeric timestamp values, when accepted for
repair tooling, are Unix milliseconds. Asset images are limited to 512 KiB;
progress bodies are limited to 256 KiB and catalog bodies to 4 MiB.

## Development

Krollect requires Rust 1.94 or newer. The **Checks** workflow runs
`cargo fmt --check`, `cargo clippy --all-targets --locked -- -D warnings`,
`cargo test --locked`, and `cargo audit` on pull requests, on pushes to `main`,
and before every image publish. It caches compiled dependencies and the `cargo-audit` binary;
caches are saved only from `main`, keyed by the exact `rustc` version and
`Cargo.lock`, and pull requests restore them without writing their own. Dependabot opens security fixes as they are published and weekly
grouped updates for Cargo crates, GitHub Actions, and the digest-pinned Docker
base images; Rust toolchain bumps stay manual because the Dockerfile, the
Checks workflow, and `rust-version` must move together.

## Operations

The container and systemd examples are in `Dockerfile`, `compose.yaml`, and
`deploy/krollect.service`. Keep the database and asset directory on persistent
storage.

### Docker Compose and GHCR

Compose uses `ghcr.io/budsft/krollect:latest`. Images are published only for
release tags: the **Publish Docker image** GitHub Actions workflow builds a
Linux AMD64 image when a `vX.Y.Z` tag is pushed, once the **Checks** job
passes; a failing check publishes nothing. Pushes to `main` run Checks without
publishing. A release publishes `vX.Y.Z`, `X.Y.Z`, and
`sha-<full-commit-SHA>`, and moves `latest` only when it is the highest
`vX.Y.Z` tag, so releasing a fix for an older line leaves `latest` alone.
Pre-release tags such as `v0.2.0-rc1` do not publish. The workflow uses the
automatic `GITHUB_TOKEN` with `packages: write`; no additional registry secret
is needed.

To release, bump `version` in `Cargo.toml` (the tag must match it), merge that
to `main`, then tag the merge commit:

```sh
git tag v0.1.5
git push origin v0.1.5
```

To re-publish an existing release, run the workflow from the repository's
**Actions** tab with the release tag selected as the ref.

Copy `.env.example` to `.env`, set the ingest and read token fingerprints,
then start or update the service:

```sh
docker compose pull
docker compose up -d
```

Set `KROLLECT_IMAGE=ghcr.io/budsft/krollect:0.1.5` in `.env` to pin a
published release. If publishing reports a package
permission error for an existing package, open its **Package settings** and under
**Manage Actions access** add `budsft/krollect` with the **Write** role.

To build and run the current checkout locally:

```sh
docker build -t krollect:local .
KROLLECT_IMAGE=krollect:local docker compose up -d --pull never
```

### Container health

The image includes a readiness check, inherited by Compose, that runs
`krollect healthcheck` every 30 seconds. Docker allows 10 seconds per check,
a 30-second startup grace period, and three consecutive failures before
marking the container unhealthy. The command probes `/health/ready` with an
8-second HTTP timeout, using the configured `KROLLECT_BIND_ADDR` and replacing
wildcard addresses with IPv4 or IPv6 loopback. It requires no bearer token,
ignores HTTP proxy settings, and does not follow redirects. It exits with
code 0 only for HTTP 200, or code 1 with a short diagnostic on failure.

Inspect status and recent probe results with:

```sh
docker compose ps
docker inspect --format '{{json .State.Health}}' "$(docker compose ps -q krollect)"
docker compose exec krollect /usr/local/bin/krollect healthcheck
```

Readiness checks SQLite connectivity and asset-directory metadata; it does
not verify write access or free disk space. API requests share one limit of
256 in-flight requests; health probes bypass it and keep only the 30-second
request timeout, so a saturated but working server stays healthy. Readiness
still needs a database connection, so sustained database contention can make
the container unhealthy.
Successful checks stay quiet at INFO logging. The `unless-stopped` restart
policy does not restart a container solely because it becomes unhealthy.

Once an updated image is published, pull it and recreate the container to
enable the check on an existing deployment:

```sh
docker compose pull
docker compose up -d --force-recreate krollect
```

### Backups

The SQLite WAL files are part of the live database and must be backed up
consistently:

```sh
sqlite3 ./data/krollect.db '.backup ./data/krollect.backup.db'
```

Restore only while Krollect is stopped, then preserve ownership and permissions
of both the database and asset directory. Asset files are content-addressed;
copying the database without the asset directory is a valid partial restore but
will make missing-image negotiation report those hashes again.

## Live logs and troubleshooting

Krollect writes timestamped, plain-text events to stdout. Every non-health
request produces a completion event with an internal request ID, HTTP method,
matched route template, response status, and elapsed milliseconds. Duration
measures response readiness, including concurrency waiting, rather than the
client finishing its download. Operation summaries report progress/catalog
changes and asset upload/reconciliation counts. Requests that change nothing
still show their unchanged counts, making repeated client uploads visible.
Client errors are warnings and server errors are errors; structured API errors
also include their stable error code. Successful health checks appear only in
debug logging.

```sh
# Use the actual container name shown by docker ps.
docker logs --follow --tail 100 CONTAINER
docker compose logs --follow --tail 100 krollect
# Limit a historical investigation to a recent window.
docker compose logs --since 10m --tail 500 krollect
```

The default filter is `RUST_LOG=krollect=info`. Set `RUST_LOG=krollect=debug`
in the Compose environment file and recreate Krollect to see request starts,
database writer waits, image provider attempts and failure reasons, fallback
selection, and refresh skips caused by fresh metadata or failure backoff.
Use `RUST_LOG=krollect=warn` to reduce output after an investigation. Restore
`krollect=info` and recreate the container when finished. Avoid a global
`RUST_LOG=debug` or `trace`: dependency logs can be noisy and are outside
Krollect's redaction guarantees.

Compose gives an exported `RUST_LOG` in its launch environment precedence over
`.env` settings and defaults. An inherited `RUST_LOG=warn` hides startup,
successful requests, and operation summaries. To explicitly enable activity
logs, use `RUST_LOG=krollect=info docker compose up -d --force-recreate --no-deps krollect`.

Tokens, token fingerprints, bodies, query strings, raw URLs, request/response
headers, and SQL statements are excluded from Krollect events. Client-provided
string fields are escaped so they cannot inject extra log lines. Background
image refreshes retain the originating request ID and indicate
`background=true`; they can complete after the HTTP response. Startup and
shutdown stages are logged, including graceful Docker `SIGTERM` handling.
There is no periodic heartbeat or general function-call tracing. A loop is
visible when it repeats an instrumented operation; arbitrary CPU loops still
require a profiler. Logs are diagnostic records, not a durable audit trail.

### Docker retention and SSD writes

The repository Compose example uses Docker's `local` driver with three 10 MB
files, compression enabled, and a 1 MB non-blocking buffer. This keeps about
30 MB of history before compression and prevents slow log storage from
applying ordinary logging backpressure to the application. Docker can drop
events when its buffer fills. Memory for this buffer belongs to Docker, not
Krollect. Krollect keeps its existing synchronous stdout writer and adds no
logging database, application log files, per-event `fsync`, or logging thread.

Rotation limits retained disk space, **not cumulative SSD writes**. More
traffic, repeated errors, or continuous debug mode produce more writes.
There is intentionally no application sampling or rate limiting. For scale,
1 KB of logs per request produces about 86 MB/day at one request/second or
864 MB/day at ten. Compression can reduce physical storage, while filesystem
and device write amplification can increase actual writes. See
[Docker delivery modes](https://docs.docker.com/engine/logging/configure/) and
[local-driver rotation](https://docs.docker.com/engine/logging/drivers/local/).
Measured release-build results and their limitations are in
[the logging performance report](docs/logging-performance.md).

## Checks

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test
```

## License

Krollect is licensed under the [MIT License](LICENSE).
