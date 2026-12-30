# What a job of the environment `image` runs in: BuildKit, git, curl and jq, `build` and `run-in`, and botq's job
# program, which JOB names: the image of botq-job/Dockerfile, by its digest. The context is this directory.
ARG JOB
FROM ${JOB} AS job
FROM debian:trixie-slim@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979
# moby/buildkit's own release, by its sum.
ARG BUILDKIT=0.35.2
ARG BUILDKIT_SHA256=4c4f173e211d644cc02b04f6af5701d570888edcc28509e2b2835fa1cff49b67
RUN set -eu; \
    apt-get update; \
    DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends ca-certificates curl git jq; \
    rm -rf /var/lib/apt/lists/*; \
    curl -fsSL --retry 3 --max-time 600 -o /tmp/buildkit.tgz \
        "https://github.com/moby/buildkit/releases/download/v$BUILDKIT/buildkit-v$BUILDKIT.linux-amd64.tar.gz"; \
    echo "$BUILDKIT_SHA256  /tmp/buildkit.tgz" | sha256sum -c --quiet --strict; \
    tar -C /usr/local -xzf /tmp/buildkit.tgz --no-same-owner bin/buildkitd bin/buildctl bin/buildkit-runc; \
    rm /tmp/buildkit.tgz
COPY build buildkit llb run-in runc /usr/local/bin/
COPY --from=job /botq-job /usr/local/bin/botq-job
