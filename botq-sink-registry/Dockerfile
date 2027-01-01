FROM rust:1.101.0-slim-bookworm@sha256:caa025454039d15b7ee1b7b546feda744fd691614fb9a9299c92b33459e0d7de AS builder
WORKDIR /build
COPY . .
RUN cargo build -p botq-sink-registry --release --locked

FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
COPY --from=builder /build/target/release/botq-sink-registry /usr/local/bin/botq-sink-registry
USER 2000:2000
ENTRYPOINT ["/usr/local/bin/botq-sink-registry"]
