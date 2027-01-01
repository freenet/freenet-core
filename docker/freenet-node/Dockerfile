# syntax=docker/dockerfile:1

# Freenet node image.
#
# The node binary is NOT rebuilt here. It is the exact statically-linked musl
# artifact published on the GitHub release, verified against that release's
# SHA256SUMS.txt manifest and the manifest's signatures.
#
# Rebuilding from source would produce a second, independently-built binary that
# can silently drift from the one the release pipeline signed and exercised in
# its auto-update canary (.github/workflows/cross-compile.yml, "Gate A"). It
# would also cost a full uncached release build on every publish, and make
# multi-arch images expensive instead of free.

ARG FREENET_VERSION=latest

# Runs on the BUILD platform so a cross-architecture build downloads and
# verifies natively instead of under QEMU. TARGETARCH selects which release
# asset to fetch.
FROM --platform=$BUILDPLATFORM debian:bookworm-slim AS fetch

ARG FREENET_VERSION
ARG TARGETARCH
ARG FREENET_RELEASE_BASE_URL=https://github.com/freenet/freenet-core/releases

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
    && rm -rf /var/lib/apt/lists/*

RUN set -eu; \
    case "${TARGETARCH:-amd64}" in \
        amd64) rust_target='x86_64-unknown-linux-musl' ;; \
        arm64) rust_target='aarch64-unknown-linux-musl' ;; \
        *) echo "unsupported architecture: ${TARGETARCH}" >&2; exit 1 ;; \
    esac; \
    if [ "${FREENET_VERSION}" = 'latest' ]; then \
        base="${FREENET_RELEASE_BASE_URL}/latest/download"; \
    else \
        base="${FREENET_RELEASE_BASE_URL}/download/${FREENET_VERSION}"; \
    fi; \
    asset="freenet-${rust_target}.tar.gz"; \
    cd /tmp; \
    echo "Fetching ${asset} from ${base}"; \
    curl -fsSL --retry 5 --retry-delay 2 -o "${asset}" "${base}/${asset}"; \
    curl -fsSL --retry 5 --retry-delay 2 -o SHA256SUMS.txt "${base}/SHA256SUMS.txt"; \
    curl -fsSL --retry 5 --retry-delay 2 -o SHA256SUMS.txt.sigset "${base}/SHA256SUMS.txt.sigset"; \
    # The manifest is the trust root here: `sha256sum -c` is only as good as the
    # SHA256SUMS.txt it reads. Like the node's own updater, require both its
    # Ed25519 and its post-quantum ML-DSA-87 signature. Debian's openssl cannot
    # check the second, so a pinned Freenet release checks both. It is trusted
    # because its archive has the SHA-256 below. The same pins are in
    # scripts/install.sh, which explains them; scripts/test-install-sh.sh fails
    # if they differ. Any failure stops the build.
    verifier_version='1.0.3'; \
    case "$(uname -m)" in \
        x86_64) verifier_target='x86_64-unknown-linux-musl'; verifier_sha256='7ee84517ae6ac28bbca5551b4eda224289fe386af52e1655d7d588a69d48444d' ;; \
        aarch64) verifier_target='aarch64-unknown-linux-musl'; verifier_sha256='e06d86b50cecf8320deaff25bb2f87b309d6b7cee04986436fd02f9a9610db20' ;; \
        *) echo "no release verifier for build machine: $(uname -m)" >&2; exit 1 ;; \
    esac; \
    mkdir /tmp/verifier; \
    curl -fsSL --retry 5 --retry-delay 2 -o /tmp/verifier/verifier.tar.gz \
        "${FREENET_RELEASE_BASE_URL}/download/v${verifier_version}/freenet-${verifier_target}.tar.gz"; \
    echo "${verifier_sha256}  /tmp/verifier/verifier.tar.gz" | sha256sum -c -; \
    tar xzf /tmp/verifier/verifier.tar.gz -C /tmp/verifier; \
    chmod 0755 /tmp/verifier/freenet; \
    /tmp/verifier/freenet verify-release /tmp \
        || { echo "ERROR: the signatures of SHA256SUMS.txt are not good; refusing to build an unverified image" >&2; exit 1; }; \
    echo verified > /tmp/signature-status; \
    # Reduce the manifest to our one asset with an exact filename match on $2
    # (stripping optional binary-mode '*'), asserting exactly one line matches
    # before running sha256sum -c.
    awk -v f="${asset}" 'NF == 2 { n = $2; sub(/^\*/, "", n); if (n == f) print }' \
        SHA256SUMS.txt > asset.sha256; \
    test "$(wc -l < asset.sha256)" -eq 1; \
    sha256sum -c asset.sha256; \
    tar xzf "${asset}"; \
    test -f freenet; \
    chmod 0755 freenet

FROM debian:bookworm-slim

ARG FREENET_VERSION

LABEL org.opencontainers.image.title="Freenet node" \
      org.opencontainers.image.description="Freenet network node, self-updating" \
      org.opencontainers.image.source="https://github.com/freenet/freenet-core" \
      org.opencontainers.image.url="https://freenet.org" \
      org.opencontainers.image.documentation="https://github.com/freenet/freenet-core/blob/main/docker/freenet-node/README.md" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0" \
      org.opencontainers.image.version="${FREENET_VERSION}"

# ca-certificates: TLS roots for the node's own update downloads.
# curl:            HEALTHCHECK below, and the usual in-container debugging.
# gosu:            drop from root to `freenet` after initializing the volume.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
        gosu \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 1000 freenet \
    && useradd --uid 1000 --gid freenet --create-home --shell /usr/sbin/nologin freenet \
    && mkdir -p /data /usr/local/lib/freenet \
    && chown freenet:freenet /data

# The pristine, image-provided binary. The node runs from a COPY of this on the
# data volume (see the entrypoint) so that `freenet update` has somewhere
# writable to install to and so an applied update survives container recreation.
# Nothing ever writes to this path, which keeps the image layer immutable.
COPY --from=fetch /tmp/freenet /usr/local/lib/freenet/freenet
# Records that the release manifest signature was verified at build time.
# Asserted by the publish workflow as a positive signal so a release image can
# never ship unverified.
COPY --from=fetch /tmp/signature-status /etc/freenet/signature-status
COPY freenet-node-startup.sh /usr/local/bin/freenet-node-startup
COPY healthcheck.sh /usr/local/bin/freenet-healthcheck

# `freenet` on PATH resolves to the RUNNING binary on the volume, so
# `docker exec <container> freenet --version` reports the version actually
# serving traffic rather than the one the image shipped with. Dangling until
# the entrypoint seeds it on first start.
RUN chmod 0755 /usr/local/lib/freenet/freenet /usr/local/bin/freenet-node-startup \
        /usr/local/bin/freenet-healthcheck \
    && ln -s /data/bin/freenet /usr/local/bin/freenet

ENV FREENET_CONFIG_DIR=/data/config \
    FREENET_DATA_DIR=/data/node \
    FREENET_BIN_DIR=/data/bin \
    NETWORK_PORT=31337 \
    WS_API_PORT=7509 \
    # Without this the node writes NOTHING to `docker logs`. Its console layer
    # is gated on stdout being a terminal, and a container's stdout is a pipe,
    # so the one deployment where stdout is the only log interface is exactly
    # the one the probe turns logging off for. This is additive: file logging
    # stays on, so `freenet service report` still has logs to collect.
    FREENET_LOG_TO_CONSOLE=1 \
    # Logs default to $HOME, which is inside the image layer, so they would be
    # discarded on every container recreate and be missing from diagnostic
    # reports. On the volume they persist, bounded by the node's own 512 MiB
    # log-directory budget (FREENET_LOG_DIR_MAX_BYTES).
    LOG_DIR=/data/logs

# UDP transport port. NETWORK_PORT above pins it, because with no explicit port
# the node binds a RANDOM free one (config.rs `default_network_api_port`) and no
# published port could reliably match it.
EXPOSE 31337/udp

# The client API is deliberately NOT exposed. It is fully privileged: it can
# read and modify contract state, identities and key material. It binds loopback
# by default, which under bridge networking is the CONTAINER's loopback and so
# is unreachable from the host at all. See README.md for how to reach it safely.

VOLUME ["/data"]

# The node drains in-flight operations for up to `shutdown_drain_secs`
# (30s default) on SIGTERM. Docker's default 10s stop timeout would kill it
# mid-drain, so compose sets a longer stop_grace_period.
STOPSIGNAL SIGTERM

# Liveness. The node exposes no dedicated health route, so this pairs the
# cheapest side-effect-free endpoint (/v1/version) with a check that OUR node
# process is the one running. See healthcheck.sh for why the API probe alone is
# not enough under host networking. It reports whether the node is up and
# serving, not whether it has peer connections.
HEALTHCHECK --interval=30s --timeout=5s --start-period=90s --retries=3 \
    CMD /usr/local/bin/freenet-healthcheck

ENTRYPOINT ["/usr/local/bin/freenet-node-startup"]
