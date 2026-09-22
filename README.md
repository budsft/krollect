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

After every Kronoir instance has moved to the achievement-image resolver, set
`KROLLECT_MIGRATE_LEGACY_ACHIEVEMENT_ASSETS=true` for one or more starts to
derive identifiers from validated source URLs and remove only unreferenced
legacy asset files. Leave it disabled during the Krollect-first rollout.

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
  `degraded` snapshots merge additively. Response `missingAssetHashes` is the
  upload negotiation list.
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
  provider metadata when a retained source stops working.
- `POST /api/v1/games/summaries` returns up to 100 requested game summaries in
  caller order, omitting unknown games. It is intended for bounded shelf views
  that must avoid one request per game.

Wire timestamps are RFC3339; numeric timestamp values, when accepted for
repair tooling, are Unix milliseconds. Asset images are limited to 512 KiB;
progress bodies are limited to 256 KiB and catalog bodies to 4 MiB.

## Operations

The container and systemd examples are in `Dockerfile`, `compose.yaml`, and
`deploy/krollect.service`. Keep the database and asset directory on persistent
storage. The SQLite WAL files are part of the live database and must be backed
up consistently:

```sh
sqlite3 ./data/krollect.db '.backup ./data/krollect.backup.db'
```

Restore only while Krollect is stopped, then preserve ownership and permissions
of both the database and asset directory. Asset files are content-addressed;
copying the database without the asset directory is a valid partial restore but
will make missing-image negotiation report those hashes again.

## Checks

```sh
cargo fmt --check
cargo clippy --all-targets --all-features -- -D warnings
cargo test
```
