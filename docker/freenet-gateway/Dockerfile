# syntax=docker/dockerfile:1

# Freenet gateway image.
#
# The gateway binary is NOT rebuilt from source here. It is the exact
# statically-linked musl artifact published on the GitHub release, verified
# against that release's SHA256SUMS.txt manifest and the manifest's
# signatures.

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
    base_url="${FREENET_RELEASE_BASE_URL%/}"; \
    if [ "${FREENET_VERSION}" = 'latest' ]; then \
        base="${base_url}/latest/download"; \
    else \
        base="${base_url}/download/${FREENET_VERSION}"; \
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
        "${base_url}/download/v${verifier_version}/freenet-${verifier_target}.tar.gz"; \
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
    mkdir -p /tmp/extract; \
    tar xzf "${asset}" -C /tmp/extract --no-same-owner --no-same-permissions; \
    test -f /tmp/extract/freenet; \
    test ! -L /tmp/extract/freenet; \
    chmod 0755 /tmp/extract/freenet

FROM debian:bookworm-slim

ARG FREENET_VERSION

LABEL org.opencontainers.image.title="Freenet gateway" \
      org.opencontainers.image.description="Freenet network gateway" \
      org.opencontainers.image.source="https://github.com/freenet/freenet-core" \
      org.opencontainers.image.url="https://freenet.org" \
      org.opencontainers.image.licenses="MIT OR Apache-2.0" \
      org.opencontainers.image.version="${FREENET_VERSION}"

# ca-certificates: TLS roots for outbound HTTPS requests.
# openssl:         per-container X25519 transport keypair generation at startup.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        ca-certificates \
        openssl \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 1000 freenet \
    && useradd --uid 1000 --gid freenet --create-home --shell /usr/sbin/nologin freenet \
    && mkdir -p /data/keys /data/config /data/node /data/logs /data/home /etc/freenet \
    && chown -R freenet:freenet /data \
    && chmod 0700 /data/keys

# Install the verified freenet binary and build-time signature status marker.
COPY --from=fetch /tmp/extract/freenet /usr/local/bin/freenet
COPY --from=fetch /tmp/signature-status /etc/freenet/signature-status

# Copy the gateway startup script and per-container keypair generator.
# generate-keypair.sh is invoked at container startup (never during image build)
# so each gateway container generates its own transport identity on the volume.
COPY freenet-gateway-startup.sh /usr/local/bin/freenet-gateway-startup.sh
COPY generate-keypair.sh /usr/local/bin/generate-keypair.sh

RUN chmod 0755 /usr/local/bin/freenet \
        /usr/local/bin/freenet-gateway-startup.sh \
        /usr/local/bin/generate-keypair.sh \
    && chmod 0644 /etc/freenet/signature-status

ENV HOME=/data/home \
    FREENET_CONFIG_DIR=/data/config \
    FREENET_DATA_DIR=/data/node \
    LOG_DIR=/data/logs \
    TRANSPORT_KEYPAIR=/data/keys/transport-keypair.pem \
    NETWORK_PORT=31337 \
    FREENET_LOG_TO_CONSOLE=1 \
    RUST_BACKTRACE=1 \
    RUST_LOG=info

# UDP transport port for gateway peer connections.
EXPOSE 31337/udp

VOLUME ["/data"]

STOPSIGNAL SIGTERM

# Non-root freenet user (uid/gid 1000); numeric ID also satisfies Kubernetes
# runAsNonRoot admission checks without requiring an explicit runAsUser.
USER 1000:1000

ENTRYPOINT ["/usr/local/bin/freenet-gateway-startup.sh"]
