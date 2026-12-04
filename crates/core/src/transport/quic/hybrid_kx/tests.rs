use ml_kem::kem::Decapsulate;

use super::*;

/// Fixed randomness for the deterministic entry points.
const SEED: [u8; 64] = {
    let mut seed = [0u8; 64];
    let mut i = 0;
    while i < 64 {
        seed[i] = i as u8;
        i += 1;
    }
    seed
};
const fn bytes_from(start: u8) -> [u8; 32] {
    let mut out = [0u8; 32];
    let mut i = 0;
    while i < 32 {
        out[i] = start + i as u8;
        i += 1;
    }
    out
}
const CLIENT_SCALAR: [u8; 32] = bytes_from(0x40);
const MESSAGE: [u8; 32] = bytes_from(0x80);
const SERVER_SCALAR: [u8; 32] = bytes_from(0xC0);

fn invalid_key_share<T>(result: Result<T, Error>) {
    match result {
        Err(Error::PeerMisbehaved(PeerMisbehaved::InvalidKeyShare)) => {}
        Err(other) => panic!("expected InvalidKeyShare, got {other:?}"),
        Ok(_) => panic!("expected InvalidKeyShare, got Ok"),
    }
}

fn client() -> Box<ClientKeyExchange> {
    Box::new(ClientKeyExchange::new(&SEED, &CLIENT_SCALAR))
}

#[test]
fn the_group_is_x25519mlkem768_for_tls13_only() {
    assert_eq!(X25519MLKEM768.name(), NamedGroup::X25519MLKEM768);
    assert_eq!(u16::from(X25519MLKEM768.name()), 0x11EC);
    assert!(X25519MLKEM768.usable_for_version(ProtocolVersion::TLSv1_3));
    assert!(!X25519MLKEM768.usable_for_version(ProtocolVersion::TLSv1_2));
    assert!(X25519MLKEM768.ffdhe_group().is_none());
}

/// The client share is the encapsulation key then the X25519 public key,
/// and the X25519 half is also offered on its own as a plain X25519 share.
#[test]
fn the_client_share_is_the_encapsulation_key_then_x25519() {
    let started = X25519MLKEM768.start().unwrap();
    assert_eq!(started.pub_key().len(), 1216);
    assert_eq!(started.group(), NamedGroup::X25519MLKEM768);
    let (group, classical) = started.hybrid_component().unwrap();
    assert_eq!(group, NamedGroup::X25519);
    assert_eq!(classical, &started.pub_key()[1184..]);

    let fixed = client();
    let decapsulation_key = DecapsulationKey768::from_seed(Array::from(SEED));
    assert_eq!(
        &fixed.pub_key()[..1184],
        &decapsulation_key.encapsulation_key().to_bytes()[..]
    );
    assert_eq!(
        &fixed.pub_key()[1184..],
        PublicKey::from(&StaticSecret::from(CLIENT_SCALAR)).as_bytes()
    );
}

/// Each `start` draws fresh randomness.
#[test]
fn every_start_is_a_fresh_key() {
    let a = X25519MLKEM768.start().unwrap();
    let b = X25519MLKEM768.start().unwrap();
    assert_ne!(a.pub_key()[..1184], b.pub_key()[..1184]);
    assert_ne!(a.pub_key()[1184..], b.pub_key()[1184..]);
}

#[test]
fn both_sides_derive_the_same_secret() {
    let started = X25519MLKEM768.start().unwrap();
    let server = X25519MLKEM768
        .start_and_complete(started.pub_key())
        .unwrap();
    assert_eq!(server.group, NamedGroup::X25519MLKEM768);
    assert_eq!(server.pub_key.len(), 1120);
    let client_secret = started.complete(&server.pub_key).unwrap();
    assert_eq!(client_secret.secret_bytes().len(), 64);
    assert_eq!(client_secret.secret_bytes(), server.secret.secret_bytes());
}

/// The server share is the ciphertext then the X25519 public key, and the
/// secret is the ML-KEM secret then the X25519 secret, each computed here
/// with the component libraries directly.
#[test]
fn the_secret_is_ml_kem_then_x25519() {
    let fixed = client();
    let server = server_complete(fixed.pub_key(), &MESSAGE, &SERVER_SCALAR).unwrap();
    let (ciphertext, server_x25519) = server.pub_key.split_at(1088);
    assert_eq!(
        server_x25519,
        PublicKey::from(&StaticSecret::from(SERVER_SCALAR)).as_bytes()
    );
    let ml_kem = DecapsulationKey768::from_seed(Array::from(SEED))
        .decapsulate_slice(ciphertext)
        .unwrap();
    let x25519 = StaticSecret::from(SERVER_SCALAR)
        .diffie_hellman(&PublicKey::from(&StaticSecret::from(CLIENT_SCALAR)));
    let expected = [&ml_kem[..], x25519.as_bytes()].concat();
    assert_eq!(server.secret.secret_bytes(), &expected[..]);
    assert_eq!(
        fixed.complete(&server.pub_key).unwrap().secret_bytes(),
        &expected[..]
    );
}

/// When the server picks plain X25519 from the client's second share, the
/// client completes with the X25519 half only.
#[test]
fn the_x25519_component_completes_alone() {
    let fixed = client();
    let server = rustls::crypto::ring::kx_group::X25519
        .start_and_complete(fixed.hybrid_component().unwrap().1)
        .unwrap();
    let secret = fixed.complete_hybrid_component(&server.pub_key).unwrap();
    assert_eq!(secret.secret_bytes(), server.secret.secret_bytes());
}

#[test]
fn shares_of_the_wrong_length_are_refused() {
    let share = client().pub_key().to_vec();
    for len in [0, 32, 1184, 1215, 1217, 2048] {
        let mut wrong = share.clone();
        wrong.resize(len, 7);
        invalid_key_share(server_complete(&wrong, &MESSAGE, &SERVER_SCALAR));
        invalid_key_share(X25519MLKEM768.start_and_complete(&wrong));
    }
    let server = server_complete(&share, &MESSAGE, &SERVER_SCALAR).unwrap();
    for len in [0, 32, 1088, 1119, 1121, 1216] {
        let mut wrong = server.pub_key.clone();
        wrong.resize(len, 7);
        invalid_key_share(client().complete(&wrong));
    }
    for len in [0, 31, 33, 1120] {
        invalid_key_share(client().complete_hybrid_component(&vec![9; len]));
    }
}

/// X25519 public keys whose result is all zeros (small-order points) are
/// refused on both sides and in the X25519-only completion.
#[test]
fn an_all_zero_x25519_result_is_refused() {
    // u = 0 and u = 1 are small-order points: any scalar gives zero.
    for point in [[0u8; 32], bytes_one()] {
        let mut share = client().pub_key().to_vec();
        share[1184..].copy_from_slice(&point);
        invalid_key_share(server_complete(&share, &MESSAGE, &SERVER_SCALAR));

        let server = server_complete(client().pub_key(), &MESSAGE, &SERVER_SCALAR).unwrap();
        let mut reply = server.pub_key.clone();
        reply[1088..].copy_from_slice(&point);
        invalid_key_share(client().complete(&reply));
        invalid_key_share(client().complete_hybrid_component(&point));
    }
}

fn bytes_one() -> [u8; 32] {
    let mut one = [0u8; 32];
    one[0] = 1;
    one
}

/// An encapsulation key with a coefficient at or above q = 3329 fails the
/// FIPS 203 modulus check and is refused.
#[test]
fn an_encapsulation_key_failing_the_modulus_check_is_refused() {
    let mut share = client().pub_key().to_vec();
    // The first coefficient is the low 12 bits of bytes 0..2.
    share[0] = 0xFF;
    share[1] |= 0x0F;
    invalid_key_share(server_complete(&share, &MESSAGE, &SERVER_SCALAR));
}

/// A tampered ciphertext decapsulates (implicit rejection) to a secret the
/// server does not hold, so the handshake fails at Finished.
#[test]
fn a_tampered_ciphertext_gives_a_different_secret() {
    let server = server_complete(client().pub_key(), &MESSAGE, &SERVER_SCALAR).unwrap();
    let mut reply = server.pub_key.clone();
    reply[100] ^= 1;
    let secret = client().complete(&reply).unwrap();
    assert_ne!(secret.secret_bytes(), server.secret.secret_bytes());
    assert_eq!(
        secret.secret_bytes()[32..],
        server.secret.secret_bytes()[32..]
    );
}

/// A vector from `aws_lc_kat.txt`.
fn kat(name: &str) -> Vec<u8> {
    let line = include_str!("aws_lc_kat.txt")
        .lines()
        .find(|line| line.split_once(' ').is_some_and(|(key, _)| key == name))
        .unwrap_or_else(|| panic!("no vector {name}"));
    hex::decode(line.split_once(' ').unwrap().1).unwrap()
}

/// Our client against aws-lc's X25519MLKEM768 server (an independent
/// implementation): our share is the one aws-lc answered, and completing
/// with aws-lc's reply gives the secret aws-lc derived.
#[test]
fn our_client_agrees_with_aws_lc() {
    let fixed = client();
    assert_eq!(fixed.pub_key(), &kat("CLIENT_SHARE")[..]);
    let secret = fixed.complete(&kat("AWS_SERVER_SHARE")).unwrap();
    assert_eq!(secret.secret_bytes(), &kat("CLIENT_SECRET")[..]);
}

/// Our server against an aws-lc X25519MLKEM768 client: our reply to its
/// share is the one aws-lc completed, and our secret is the one it derived.
#[test]
fn our_server_agrees_with_aws_lc() {
    let server = server_complete(&kat("AWS_CLIENT_SHARE"), &MESSAGE, &SERVER_SCALAR).unwrap();
    assert_eq!(server.pub_key, kat("SERVER_SHARE"));
    assert_eq!(server.secret.secret_bytes(), &kat("SERVER_SECRET")[..]);
}

/// Every vector in `aws_lc_kat.txt` has the draft's length and appears once,
/// so a truncated or hand-edited file fails here rather than as a mismatch
/// the two tests above would report as a disagreement with aws-lc.
#[test]
fn the_aws_lc_vectors_have_the_drafts_lengths() {
    let expected = [
        ("CLIENT_SHARE", CLIENT_SHARE_LEN),
        ("AWS_SERVER_SHARE", SERVER_SHARE_LEN),
        ("CLIENT_SECRET", SHARED_SECRET_LEN),
        ("AWS_CLIENT_SHARE", CLIENT_SHARE_LEN),
        ("SERVER_SHARE", SERVER_SHARE_LEN),
        ("SERVER_SECRET", SHARED_SECRET_LEN),
    ];
    let names: Vec<&str> = include_str!("aws_lc_kat.txt")
        .lines()
        .filter(|line| !line.starts_with('#') && !line.trim().is_empty())
        .map(|line| line.split_once(' ').expect("NAME hex").0)
        .collect();
    assert_eq!(
        names,
        expected.iter().map(|(name, _)| *name).collect::<Vec<_>>()
    );
    for (name, len) in expected {
        assert_eq!(kat(name).len(), len, "{name}");
    }
    assert_eq!((CLIENT_SHARE_LEN, SERVER_SHARE_LEN), (1216, 1120));
}
