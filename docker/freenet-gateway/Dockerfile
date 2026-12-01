# syntax=docker/dockerfile:1

# Freenet gateway image.
#
# The gateway binary is NOT rebuilt from source here. It is the exact
# statically-linked musl artifact published on the GitHub release, verified
# against that release's SHA256SUMS.txt manifest and the manifest's ed25519
# signature.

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
        openssl \
    && rm -rf /var/lib/apt/lists/*

# Public half of the release-signing key. The private half exists only as the
# FREENET_RELEASE_SIGNING_KEY CI secret. Pinned against the copy compiled into
# the binary by `release_pubkey_matches_docker_image_key` in
# crates/core/src/bin/commands/update.rs, so a key rotation that misses this
# file fails CI rather than breaking image builds with a bad signature.
COPY release-signing-key.der /etc/freenet/release-signing-key.der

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
    # Signature handling mirrors the node's own updater, which sets
    # REQUIRE_RELEASE_SIGNATURE = true: every release must publish a valid
    # SHA256SUMS.txt.sig. The manifest is the trust root here, since
    # `sha256sum -c` is only as good as the SHA256SUMS.txt it reads. Any
    # non-200 status (including 404, 403 rate limits, proxy/TLS errors, or DNS
    # blips) aborts the build so no unverified image can be produced.
    sig_status="$(curl -sSL --retry 3 --retry-delay 2 \
        -o SHA256SUMS.txt.sig -w '%{http_code}' \
        "${base}/SHA256SUMS.txt.sig" || echo 000)"; \
    case "${sig_status}" in \
        200) \
            openssl pkeyutl -verify -pubin -keyform DER \
                -inkey /etc/freenet/release-signing-key.der \
                -rawin -in SHA256SUMS.txt -sigfile SHA256SUMS.txt.sig; \
            echo "Release manifest signature verified"; \
            echo verified > /tmp/signature-status ;; \
        *) \
            echo "ERROR: could not fetch SHA256SUMS.txt.sig (HTTP ${sig_status}); refusing to build an unverified image" >&2; \
            exit 1 ;; \
    esac; \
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
