FROM rust:1.94-bookworm AS builder
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY migrations ./migrations
COPY src ./src
COPY openapi.json README.md ./
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN groupadd --system --gid 10001 krollect \
 && useradd --system --uid 10001 --gid krollect --home-dir /var/lib/krollect --no-create-home krollect \
 && mkdir -p /var/lib/krollect/data/assets \
 && chown -R krollect:krollect /var/lib/krollect
COPY --from=builder /src/target/release/krollect /usr/local/bin/krollect
USER krollect:krollect
WORKDIR /var/lib/krollect
ENV KROLLECT_BIND_ADDR=0.0.0.0:8787 \
    KROLLECT_DATABASE_URL=sqlite:///var/lib/krollect/data/krollect.db \
    KROLLECT_ASSET_DIR=/var/lib/krollect/data/assets
EXPOSE 8787
HEALTHCHECK --interval=30s --timeout=10s --start-period=30s --retries=3 \
    CMD ["/usr/local/bin/krollect", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/krollect"]
