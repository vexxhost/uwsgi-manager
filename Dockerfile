# syntax=docker/dockerfile:1
FROM rust:1-alpine@sha256:1906bb6dd3d6de828a5b0707f06fb35c1f1de4e79c3bceb0193df54e7caa6d32 AS builder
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
