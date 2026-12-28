ARG BINARY_SOURCE=source

# ── Stage 1: build (source path) ─────────────────────────────────────────────
FROM rust:1.100.1-slim-bookworm@sha256:e7e97f5b70b6b2ddad4aa07a235d2cf56863618ea254483aebf9e93fbac6f3bc AS rust

FROM rust AS builder

WORKDIR /build
COPY . .
# Static: it runs in any image, and with a libc of the image's it would be the image's program.
RUN target="$(rustc -vV | sed -n 's/^host: //p')" \
    && RUSTFLAGS='-C target-feature=+crt-static' \
        cargo build -p botq-job --release --locked --target "$target" \
    && cp "target/$target/release/botq-job" /botq-job

# ── Stage 2: source binary ────────────────────────────────────────────────────
FROM scratch AS source
COPY --from=builder /botq-job /botq-job

# ── Stage 3: prebuilt binary ──────────────────────────────────────────────────
FROM scratch AS prebuilt
COPY .ci-prebuilt/botq-job/botq-job /botq-job

FROM ${BINARY_SOURCE} AS binary-source

# Either of them, looked at.
FROM rust AS checked
COPY --from=binary-source /botq-job /botq-job
RUN readelf --program-headers --wide /botq-job > /headers \
    && if grep INTERP /headers; then echo 'botq-job is not static' >&2; exit 1; fi

# ── Stage 4: the program alone ────────────────────────────────────────────────
# For the jobs' image to take it from:
#
#     COPY --from=NAME@sha256:DIGEST /botq-job /usr/local/bin/botq-job
#
# Not to be read by its user: so what the API starts of it in a pod is closed to the pod's job from the start, where
# the job isn't root.
FROM scratch

ARG BINARY_SOURCE=source

COPY --chmod=0711 --from=checked /botq-job /botq-job

ENTRYPOINT ["/botq-job"]
