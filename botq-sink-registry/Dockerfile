FROM rust:1.100.1-slim-bookworm@sha256:47145dcd375f5f2a29b245a79009b5a341c6001cf42e9bff5f5e5ab9f4abf16a AS builder
WORKDIR /build
COPY . .
RUN cargo build -p botq-sink-registry --release --locked

FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
COPY --from=builder /build/target/release/botq-sink-registry /usr/local/bin/botq-sink-registry
USER 2000:2000
ENTRYPOINT ["/usr/local/bin/botq-sink-registry"]
