//! Interop harness: freenet-core's X25519MLKEM768 (`hybrid_kx.rs`, compiled
//! here unchanged) against rustls's aws-lc-rs X25519MLKEM768, an independent
//! implementation. It regenerates the known-answer vectors that
//! `hybrid_kx/tests.rs` checks in CI.
//!
//! aws-lc-rs is banned in freenet-core's `deny.toml`, so this is its own
//! workspace and is never built with freenet-core. It needs a C toolchain and
//! cmake (for aws-lc-sys). To regenerate the vectors:
//!
//! ```sh
//! cd crates/core/src/transport/quic/hybrid_kx/aws-lc-interop
//! cargo run --locked --release -- ../aws_lc_kat.txt
//! cd - && cargo test -p freenet --lib hybrid_kx
//! ```
//!
//! It exits non-zero, writing nothing, unless every check passes:
//!
//! - full TLS 1.3 handshakes complete, with application data, between this
//!   group and aws-lc's in both directions, both restricted to 0x11EC;
//! - freenet-core's group list and aws-lc's default list negotiate 0x11EC
//!   both ways;
//! - with the fixed randomness of `tests.rs` on our side, our client and
//!   aws-lc's server derive the same secret, as do aws-lc's client and our
//!   server, and every vector has the draft's length.
//!
//! aws-lc's side uses fresh random keys, so a regenerated file differs from
//! the committed one in the `AWS_*` lines and the values derived from them.
//! Any regenerated file is a valid set of vectors.
#![allow(dead_code)]

#[path = "../../../hybrid_kx.rs"]
mod hybrid_kx;

use std::fmt::Write as _;
use std::sync::Arc;

use rustls::crypto::aws_lc_rs::kx_group as aws_kx;
use rustls::crypto::{ActiveKeyExchange, CryptoProvider, SupportedKxGroup};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName};
use rustls::{ClientConnection, NamedGroup, ServerConnection};

/// The fixed randomness of `hybrid_kx/tests.rs` (`SEED`, `CLIENT_SCALAR`,
/// `MESSAGE`, `SERVER_SCALAR`).
const SEED: [u8; 64] = fill(0x00);
const CLIENT_SCALAR: [u8; 32] = fill(0x40);
const MESSAGE: [u8; 32] = fill(0x80);
const SERVER_SCALAR: [u8; 32] = fill(0xC0);

const fn fill<const N: usize>(start: u8) -> [u8; N] {
    let mut out = [0u8; N];
    let mut i = 0;
    while i < N {
        out[i] = start + i as u8;
        i += 1;
    }
    out
}

/// ring with only our group.
fn ours() -> CryptoProvider {
    let mut provider = rustls::crypto::ring::default_provider();
    provider.kx_groups = vec![hybrid_kx::X25519MLKEM768];
    provider
}

/// ring with our group first, as freenet-core's `provider()` builds it.
fn ours_full() -> CryptoProvider {
    let mut provider = rustls::crypto::ring::default_provider();
    provider.kx_groups.insert(0, hybrid_kx::X25519MLKEM768);
    provider
}

/// aws-lc-rs with `groups`.
fn aws(groups: Vec<&'static dyn SupportedKxGroup>) -> CryptoProvider {
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    provider.kx_groups = groups;
    provider
}

/// A TLS 1.3 handshake in memory, then application data from client to
/// server (both sides derived the same keys). Returns the group each side
/// negotiated.
fn handshake(client: CryptoProvider, server: CryptoProvider) -> (NamedGroup, NamedGroup) {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let cert_der = CertificateDer::from(cert.cert.der().to_vec());
    let key = PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(cert.key_pair.serialize_der()));
    let mut roots = rustls::RootCertStore::empty();
    roots.add(cert_der.clone()).unwrap();
    let server = rustls::ServerConfig::builder_with_provider(Arc::new(server))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert_der], key)
        .unwrap();
    let client = rustls::ClientConfig::builder_with_provider(Arc::new(client))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth();
    let name = ServerName::try_from("localhost").unwrap();
    let mut c = ClientConnection::new(Arc::new(client), name).unwrap();
    let mut s = ServerConnection::new(Arc::new(server)).unwrap();
    for _ in 0..20 {
        let mut buf = Vec::new();
        while c.wants_write() {
            c.write_tls(&mut buf).unwrap();
        }
        if !buf.is_empty() {
            s.read_tls(&mut &buf[..]).unwrap();
            s.process_new_packets().expect("server");
        }
        let mut buf = Vec::new();
        while s.wants_write() {
            s.write_tls(&mut buf).unwrap();
        }
        if !buf.is_empty() {
            c.read_tls(&mut &buf[..]).unwrap();
            c.process_new_packets().expect("client");
        }
        if !c.is_handshaking() && !s.is_handshaking() {
            use std::io::{Read, Write};
            c.writer().write_all(b"ping").unwrap();
            let mut buf = Vec::new();
            while c.wants_write() {
                c.write_tls(&mut buf).unwrap();
            }
            s.read_tls(&mut &buf[..]).unwrap();
            s.process_new_packets().unwrap();
            let mut got = [0u8; 4];
            s.reader().read_exact(&mut got).unwrap();
            assert_eq!(&got, b"ping");
            return (
                c.negotiated_key_exchange_group().unwrap().name(),
                s.negotiated_key_exchange_group().unwrap().name(),
            );
        }
    }
    panic!("the handshake did not complete");
}

fn main() {
    let out = std::env::args()
        .nth(1)
        .expect("usage: <path to aws_lc_kat.txt>");
    let hybrid = (NamedGroup::X25519MLKEM768, NamedGroup::X25519MLKEM768);
    assert_eq!(handshake(ours(), aws(vec![aws_kx::X25519MLKEM768])), hybrid);
    assert_eq!(handshake(aws(vec![aws_kx::X25519MLKEM768]), ours()), hybrid);
    let aws_default = rustls::crypto::aws_lc_rs::default_provider;
    assert_eq!(handshake(ours_full(), aws_default()), hybrid);
    assert_eq!(handshake(aws_default(), ours_full()), hybrid);
    println!("handshakes: 0x11EC negotiated against aws-lc in every direction");

    // Our client, aws-lc's server.
    let client = Box::new(hybrid_kx::ClientKeyExchange::new(&SEED, &CLIENT_SCALAR));
    let client_share = client.pub_key().to_vec();
    let aws_server = aws_kx::X25519MLKEM768
        .start_and_complete(&client_share)
        .unwrap();
    let client_secret = client.complete(&aws_server.pub_key).unwrap();
    assert_eq!(
        client_secret.secret_bytes(),
        aws_server.secret.secret_bytes()
    );
    // aws-lc's client, our server.
    let aws_client = aws_kx::X25519MLKEM768.start().unwrap();
    let aws_client_share = aws_client.pub_key().to_vec();
    let server = hybrid_kx::server_complete(&aws_client_share, &MESSAGE, &SERVER_SCALAR).unwrap();
    let aws_secret = aws_client.complete(&server.pub_key).unwrap();
    assert_eq!(aws_secret.secret_bytes(), server.secret.secret_bytes());
    println!("vectors: both directions agree with aws-lc");

    let vectors: [(&str, &[u8], usize); 6] = [
        ("CLIENT_SHARE", &client_share, hybrid_kx::CLIENT_SHARE_LEN),
        (
            "AWS_SERVER_SHARE",
            &aws_server.pub_key,
            hybrid_kx::SERVER_SHARE_LEN,
        ),
        ("CLIENT_SECRET", aws_server.secret.secret_bytes(), 64),
        (
            "AWS_CLIENT_SHARE",
            &aws_client_share,
            hybrid_kx::CLIENT_SHARE_LEN,
        ),
        ("SERVER_SHARE", &server.pub_key, hybrid_kx::SERVER_SHARE_LEN),
        ("SERVER_SECRET", aws_secret.secret_bytes(), 64),
    ];
    let mut text = String::from(HEADER);
    for (name, bytes, len) in vectors {
        assert_eq!(bytes.len(), len, "{name}");
        writeln!(text, "{name} {}", hex::encode(bytes)).unwrap();
    }
    std::fs::write(&out, text).unwrap();
    println!("wrote {out}");
}

const HEADER: &str = "\
# X25519MLKEM768 known-answer vectors against an independent implementation:
# rustls 0.23.46's aws-lc-rs provider (kx_group::X25519MLKEM768). Written by
# the harness in aws-lc-interop/ (its own workspace, since aws-lc-rs is banned
# in this workspace's deny.toml; recipe in aws-lc-interop/src/main.rs), which
# also completes full TLS 1.3 handshakes between this group and aws-lc's in
# both directions before writing.
#
# Our side used the fixed randomness in tests.rs: ML-KEM seed d||z = 00..3f,
# client X25519 scalar = 40..5f, ML-KEM message m = 80..9f, server X25519
# scalar = c0..df. aws-lc's side used its own random keys.
#
# CLIENT_*: our client share; aws-lc's server reply to it and the secret
#           aws-lc derived.
# SERVER_*: aws-lc's client share; our server reply to it and the secret
#           aws-lc derived from that reply.
";
