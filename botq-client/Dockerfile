# ── Stage 1: build ────────────────────────────────────────────────────────────
FROM rust:1.100.1-slim-bookworm@sha256:47145dcd375f5f2a29b245a79009b5a341c6001cf42e9bff5f5e5ab9f4abf16a AS builder

WORKDIR /build
COPY . .
# A static binary, so that it runs in any image.
RUN target="$(rustc -vV | sed -n 's/^host: //p')" \
    && RUSTFLAGS='-C target-feature=+crt-static' \
        cargo build -p botq-client --release --locked --target "$target" \
    && cp "target/$target/release/botq" /botq \
    && if readelf --program-headers --wide /botq | grep INTERP; then echo 'botq is not static' >&2; exit 1; fi \
    && /botq --version

# ── Stage 2: only the binary ─────────────────────────────────────────────────
# To copy it into another image:
#
#     COPY --from=NAME@sha256:DIGEST /usr/local/bin/botq /usr/local/bin/botq
FROM scratch

COPY --from=builder /botq /usr/local/bin/botq

ENTRYPOINT ["/usr/local/bin/botq"]
