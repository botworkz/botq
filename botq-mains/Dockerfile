FROM rust:1.101.0-slim-bookworm@sha256:caa025454039d15b7ee1b7b546feda744fd691614fb9a9299c92b33459e0d7de AS builder
WORKDIR /build
COPY . .
RUN cargo build -p botq-mains --release --locked

FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
# git fetches the repositories, and pushes commits to botq. The certificates are for repositories with an https URL.
# hadolint ignore=DL3008
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates git \
    && rm -rf /var/lib/apt/lists/*
COPY --from=builder /build/target/release/botq-mains /usr/local/bin/botq-mains
USER 2000:2000
ENTRYPOINT ["/usr/local/bin/botq-mains"]
