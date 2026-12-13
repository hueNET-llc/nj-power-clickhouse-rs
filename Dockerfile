FROM rust:1-alpine AS builder

RUN apk add --no-cache musl-dev

WORKDIR /app

# Cache dependency builds separately from the source
COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src && \
    echo "fn main() {}" > src/main.rs && \
    cargo build --release && \
    rm -rf src

COPY src ./src
RUN touch src/main.rs && cargo build --release

FROM alpine:3.21

# curl is only used by scripts/migrate.sh
RUN apk add --no-cache ca-certificates tzdata curl

COPY --from=builder /app/target/release/nj-power-clickhouse-rs /usr/local/bin/nj-power-clickhouse-rs
COPY tables.sql /usr/share/nj-power-clickhouse-rs/tables.sql
COPY scripts/migrate.sh /usr/share/nj-power-clickhouse-rs/scripts/migrate.sh

ENTRYPOINT ["/usr/local/bin/nj-power-clickhouse-rs"]
