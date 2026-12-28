# syntax=docker/dockerfile:1
FROM rust:1-alpine AS builder
RUN apk add --no-cache musl-dev
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY crates ./crates
RUN cargo build --release --locked --bin uwsgi-manager \
    && mkdir -p /out \
    && install -m 0755 target/release/uwsgi-manager /out/uwsgi-manager \
    && ln -s /uwsgi-manager /out/uwsgi-shutdown-manager

FROM scratch
COPY --from=builder /out/ /
ENTRYPOINT ["/uwsgi-manager"]
