//! Signs freenet-core release manifests with the hybrid signature set the
//! auto-updater verifies (#6564), and derives the public key sets baked into
//! the binary.
//!
//! The format, the key sets and the verification policy are documented in
//! `crates/core/src/bin/commands/update/release_keys.rs`. In short: every
//! release publishes `SHA256SUMS.txt.sigset`, a `freenet_crypto::SignatureSet`
//! over the exact bytes of `SHA256SUMS.txt` under [`MANIFEST_DOMAIN`], with one
//! entry for each of Ed25519 and ML-DSA-87.
//!
//! For the **release** key set the Ed25519 entry is signed by openssl with the
//! existing `FREENET_RELEASE_SIGNING_KEY` (the PEM never reaches this tool):
//! `ed25519-message` writes the framed message, openssl signs it, and `sign
//! --ed25519-sig` assembles the set. The post-quantum keys come from a 32-byte
//! seed (`FREENET_RELEASE_PQ_SIGNING_SEED`). For the offline **recovery** key
//! set every key, Ed25519 included, comes from one seed (`--derive-ed25519`).
//!
//! Secret seeds are read from a file or an environment variable and are never
//! printed. Every signing command verifies its own output against the
//! committed key set before writing it.

use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail, ensure};
use clap::{Args, Parser, Subcommand};
use freenet_crypto::{
    AlgId, Signature, SignatureSet, SigningKeySet, VerifyingKey, VerifyingKeySet,
};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

/// Signing domain. Must equal `MANIFEST_DOMAIN` in
/// `crates/core/src/bin/commands/update/release_keys.rs` (pinned by a test).
const MANIFEST_DOMAIN: &[u8] = b"freenet-core release SHA256SUMS v1";

/// Algorithms every release signature set carries. Must equal `REQUIRED` in
/// `release_keys.rs` (pinned by a test).
const REQUIRED: [AlgId; 2] = [AlgId::ED25519, AlgId::ML_DSA_87];

/// The post-quantum half of the release key set.
const PQ: [AlgId; 1] = [AlgId::ML_DSA_87];

/// Public seeds of the placeholder key sets committed until the real keys
/// exist. Anyone can sign with them, which is why
/// `scripts/check-release-keys.sh` fails every release while one is committed.
/// Must match the seeds in `release_keys.rs` tests.
const PLACEHOLDER_RELEASE_SEED: [u8; 32] = [0x52; 32];
const PLACEHOLDER_RECOVERY_SEED: [u8; 32] = [0x56; 32];

#[derive(Parser)]
#[command(name = "freenet-release-sign", about)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Write a new random 32-byte seed (64 hex characters) to a new file with
    /// mode 0600. Refuses to overwrite.
    NewSeed {
        #[arg(long)]
        out: PathBuf,
    },
    /// Derive a public key set from a seed and write its canonical encoding.
    Keyset {
        #[command(flatten)]
        seed: SeedSource,
        #[command(flatten)]
        ed25519: Ed25519Source,
        #[arg(long)]
        out: PathBuf,
    },
    /// Write the framed message the Ed25519 entry signs, for openssl.
    Ed25519Message {
        #[arg(long)]
        manifest: PathBuf,
        #[arg(long)]
        out: PathBuf,
    },
    /// Sign a manifest and write the signature set, after verifying it against
    /// `--keyset`.
    Sign {
        #[command(flatten)]
        seed: SeedSource,
        /// Ed25519 signature (64 bytes) over the `ed25519-message` output,
        /// made by openssl with the release key. Mutually exclusive with
        /// `--derive-ed25519`.
        #[arg(long, conflicts_with = "derive_ed25519")]
        ed25519_sig: Option<PathBuf>,
        /// Derive the Ed25519 key from the seed too (recovery key set).
        #[arg(long)]
        derive_ed25519: bool,
        #[arg(long)]
        manifest: PathBuf,
        /// The committed key set the result must verify against.
        #[arg(long)]
        keyset: PathBuf,
        #[arg(long)]
        out: PathBuf,
    },
    /// Verify a signature set against a key set (every required algorithm).
    Verify {
        #[arg(long)]
        keyset: PathBuf,
        #[arg(long)]
        manifest: PathBuf,
        #[arg(long)]
        sigset: PathBuf,
    },
    /// Print a key set's algorithms and key digests.
    Show {
        #[arg(long)]
        keyset: PathBuf,
    },
    /// For an independent check with OpenSSL >= 3.5: write, per algorithm, the
    /// public key as SubjectPublicKeyInfo DER (`<alg>.der`), the framed message
    /// (`<alg>.msg`) and the raw signature (`<alg>.sig`), so that
    /// `openssl pkeyutl -verify -pubin -keyform DER -inkey <alg>.der -rawin
    /// -in <alg>.msg -sigfile <alg>.sig` verifies each entry.
    OpensslExport {
        #[arg(long)]
        keyset: PathBuf,
        #[arg(long)]
        manifest: PathBuf,
        #[arg(long)]
        sigset: PathBuf,
        #[arg(long)]
        dir: PathBuf,
    },
}

#[derive(Args)]
struct SeedSource {
    /// File holding the 64-hex-character seed.
    #[arg(long, group = "seed_src")]
    seed_file: Option<PathBuf>,
    /// Environment variable holding the 64-hex-character seed.
    #[arg(long, group = "seed_src")]
    seed_env: Option<String>,
    /// Use a PUBLIC placeholder seed (`release` or `recovery`). Never for a
    /// real release.
    #[arg(long, group = "seed_src")]
    placeholder: Option<String>,
}

#[derive(Args)]
struct Ed25519Source {
    /// Raw Ed25519 public key (64 hex) for the key set's Ed25519 entry
    /// (release key set: the existing FREENET_RELEASE_PUBKEY).
    #[arg(long, conflicts_with = "derive_ed25519")]
    ed25519_pubkey_hex: Option<String>,
    /// Derive the Ed25519 key from the seed (recovery and placeholder sets).
    #[arg(long)]
    derive_ed25519: bool,
}

fn main() -> Result<()> {
    match Cli::parse().command {
        Command::NewSeed { out } => new_seed(&out),
        Command::Keyset { seed, ed25519, out } => {
            let seed = seed.load()?;
            let keys = derive_keyset(&seed, &ed25519)?;
            write_new(&out, &keys.to_bytes())?;
            show(&keys);
            Ok(())
        }
        Command::Ed25519Message { manifest, out } => {
            let payload = read(&manifest)?;
            let msg = freenet_crypto::signed_message(MANIFEST_DOMAIN, AlgId::ED25519, &payload)
                .map_err(crypto)?;
            fs::write(&out, msg).with_context(|| format!("writing {}", out.display()))
        }
        Command::Sign {
            seed,
            ed25519_sig,
            derive_ed25519,
            manifest,
            keyset,
            out,
        } => {
            let seed = seed.load()?;
            let payload = read(&manifest)?;
            ensure!(!payload.is_empty(), "{} is empty", manifest.display());
            let ed = match (ed25519_sig, derive_ed25519) {
                (Some(path), false) => Ed25519Entry::External(read(&path)?),
                (None, true) => Ed25519Entry::Derive,
                _ => bail!("give exactly one of --ed25519-sig or --derive-ed25519"),
            };
            let sigs = sign(&seed, ed, &payload)?;
            let keys = VerifyingKeySet::from_bytes(&read(&keyset)?).map_err(crypto)?;
            keys.verify(&REQUIRED, MANIFEST_DOMAIN, &payload, &sigs)
                .map_err(|e| {
                    anyhow::anyhow!(
                        "the signature set does not verify against {} ({e:?}); \
                         the signing secrets do not match the committed key set, refusing to write it",
                        keyset.display()
                    )
                })?;
            fs::write(&out, sigs.to_bytes())
                .with_context(|| format!("writing {}", out.display()))?;
            println!(
                "Wrote {} ({} bytes), verified against {}",
                out.display(),
                sigs.to_bytes().len(),
                keyset.display()
            );
            Ok(())
        }
        Command::Verify {
            keyset,
            manifest,
            sigset,
        } => {
            let keys = VerifyingKeySet::from_bytes(&read(&keyset)?).map_err(crypto)?;
            let sigs = SignatureSet::from_bytes(&read(&sigset)?).map_err(crypto)?;
            keys.verify(&REQUIRED, MANIFEST_DOMAIN, &read(&manifest)?, &sigs)
                .map_err(crypto)?;
            println!(
                "OK: {} verifies against {}",
                sigset.display(),
                keyset.display()
            );
            Ok(())
        }
        Command::Show { keyset } => {
            show(&VerifyingKeySet::from_bytes(&read(&keyset)?).map_err(crypto)?);
            Ok(())
        }
        Command::OpensslExport {
            keyset,
            manifest,
            sigset,
            dir,
        } => openssl_export(&keyset, &manifest, &sigset, &dir),
    }
}

impl SeedSource {
    fn load(&self) -> Result<Zeroizing<[u8; 32]>> {
        let text = match (&self.seed_file, &self.seed_env, &self.placeholder) {
            (Some(path), None, None) => Zeroizing::new(
                fs::read_to_string(path)
                    .with_context(|| format!("reading the seed file {}", path.display()))?,
            ),
            (None, Some(var), None) => Zeroizing::new(
                std::env::var(var)
                    .with_context(|| format!("environment variable {var} is not set"))?,
            ),
            (None, None, Some(which)) => {
                let seed = match which.as_str() {
                    "release" => PLACEHOLDER_RELEASE_SEED,
                    "recovery" => PLACEHOLDER_RECOVERY_SEED,
                    other => bail!("unknown placeholder {other:?} (release or recovery)"),
                };
                eprintln!(
                    "WARNING: using the PUBLIC {which} placeholder seed; never for a release"
                );
                return Ok(Zeroizing::new(seed));
            }
            _ => bail!("give exactly one of --seed-file, --seed-env or --placeholder"),
        };
        parse_seed(text.trim())
    }
}

fn parse_seed(hex_text: &str) -> Result<Zeroizing<[u8; 32]>> {
    // Do not include the input in any error: it is a secret.
    ensure!(
        hex_text.len() == 64,
        "the seed must be 64 hex characters, got {} characters",
        hex_text.len()
    );
    let mut seed = Zeroizing::new([0u8; 32]);
    hex::decode_to_slice(hex_text, seed.as_mut())
        .map_err(|_| anyhow::anyhow!("the seed is not valid hex"))?;
    Ok(seed)
}

fn new_seed(out: &Path) -> Result<()> {
    let mut seed = Zeroizing::new([0u8; 32]);
    getrandom::fill(seed.as_mut()).map_err(|e| anyhow::anyhow!("OS randomness: {e}"))?;
    let text = Zeroizing::new(hex::encode(seed.as_ref()));
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts
        .open(out)
        .with_context(|| format!("creating {} (it must not exist yet)", out.display()))?;
    f.write_all(text.as_bytes())?;
    f.write_all(b"\n")?;
    f.sync_all()?;
    println!("Wrote a new seed to {} (mode 0600)", out.display());
    Ok(())
}

fn derive_keyset(seed: &[u8; 32], ed25519: &Ed25519Source) -> Result<VerifyingKeySet> {
    match (&ed25519.ed25519_pubkey_hex, ed25519.derive_ed25519) {
        (None, true) => Ok(SigningKeySet::from_seed(seed, &REQUIRED)
            .map_err(crypto)?
            .verifying_keys()),
        (Some(hex_key), false) => {
            let raw = hex::decode(hex_key.trim()).context("--ed25519-pubkey-hex is not hex")?;
            ensure!(raw.len() == 32, "an Ed25519 public key is 32 bytes");
            let pq = SigningKeySet::from_seed(seed, &PQ)
                .map_err(crypto)?
                .verifying_keys();
            let mut keys = vec![VerifyingKey::new(AlgId::ED25519, raw).map_err(crypto)?];
            keys.extend(pq.keys().iter().cloned());
            VerifyingKeySet::new(keys).map_err(crypto)
        }
        _ => bail!("give exactly one of --ed25519-pubkey-hex or --derive-ed25519"),
    }
}

enum Ed25519Entry {
    /// A signature over the framed message, made elsewhere (openssl).
    External(Vec<u8>),
    /// Derive the Ed25519 key from the seed.
    Derive,
}

fn sign(seed: &[u8; 32], ed: Ed25519Entry, payload: &[u8]) -> Result<SignatureSet> {
    match ed {
        Ed25519Entry::Derive => SigningKeySet::from_seed(seed, &REQUIRED)
            .map_err(crypto)?
            .sign(MANIFEST_DOMAIN, payload)
            .map_err(crypto),
        Ed25519Entry::External(ed_sig) => {
            ensure!(
                ed_sig.len() == 64,
                "the Ed25519 signature must be 64 bytes, got {}",
                ed_sig.len()
            );
            let pq = SigningKeySet::from_seed(seed, &PQ)
                .map_err(crypto)?
                .sign(MANIFEST_DOMAIN, payload)
                .map_err(crypto)?;
            let mut sigs = vec![Signature::new(AlgId::ED25519, ed_sig).map_err(crypto)?];
            sigs.extend(pq.signatures().iter().cloned());
            SignatureSet::new(sigs).map_err(crypto)
        }
    }
}

fn show(keys: &VerifyingKeySet) {
    let bytes = keys.to_bytes();
    println!(
        "key set: {} bytes, sha256 {}",
        bytes.len(),
        hex::encode(Sha256::digest(&bytes))
    );
    for k in keys.keys() {
        if k.body().len() <= 32 {
            println!("  {}: {}", k.alg(), hex::encode(k.body()));
        } else {
            println!(
                "  {}: {} bytes, sha256 {}",
                k.alg(),
                k.body().len(),
                hex::encode(Sha256::digest(k.body()))
            );
        }
    }
}

/// DER length octets.
fn der_len(len: usize) -> Vec<u8> {
    match len {
        0..=0x7f => vec![len as u8],
        0x80..=0xff => vec![0x81, len as u8],
        _ => vec![0x82, (len >> 8) as u8, len as u8],
    }
}

/// SubjectPublicKeyInfo DER for a raw public key (RFC 8410 / FIPS 204
/// OIDs, no parameters).
fn spki_der(alg: AlgId, raw: &[u8]) -> Result<Vec<u8>> {
    let oid: &[u8] = match alg {
        AlgId::ED25519 => &[0x2b, 0x65, 0x70],
        AlgId::ML_DSA_87 => &[0x60, 0x86, 0x48, 0x01, 0x65, 0x03, 0x04, 0x03, 0x13],
        other => bail!("no OID for {other}"),
    };
    let mut alg_id = vec![0x06];
    alg_id.extend(der_len(oid.len()));
    alg_id.extend_from_slice(oid);
    let mut alg_seq = vec![0x30];
    alg_seq.extend(der_len(alg_id.len()));
    alg_seq.extend(alg_id);
    let mut bits = vec![0x03];
    bits.extend(der_len(raw.len() + 1));
    bits.push(0);
    bits.extend_from_slice(raw);
    let mut out = vec![0x30];
    out.extend(der_len(alg_seq.len() + bits.len()));
    out.extend(alg_seq);
    out.extend(bits);
    Ok(out)
}

fn alg_file_stem(alg: AlgId) -> &'static str {
    match alg {
        AlgId::ED25519 => "ed25519",
        AlgId::ML_DSA_87 => "ml-dsa-87",
        _ => "unknown",
    }
}

fn openssl_export(keyset: &Path, manifest: &Path, sigset: &Path, dir: &Path) -> Result<()> {
    let keys = VerifyingKeySet::from_bytes(&read(keyset)?).map_err(crypto)?;
    let sigs = SignatureSet::from_bytes(&read(sigset)?).map_err(crypto)?;
    let payload = read(manifest)?;
    fs::create_dir_all(dir)?;
    for alg in REQUIRED {
        let key = keys
            .get(alg)
            .with_context(|| format!("{} has no {alg} key", keyset.display()))?;
        let sig = sigs
            .get(alg)
            .with_context(|| format!("{} has no {alg} signature", sigset.display()))?;
        let stem = alg_file_stem(alg);
        fs::write(dir.join(format!("{stem}.der")), spki_der(alg, key.body())?)?;
        fs::write(
            dir.join(format!("{stem}.msg")),
            freenet_crypto::signed_message(MANIFEST_DOMAIN, alg, &payload).map_err(crypto)?,
        )?;
        fs::write(dir.join(format!("{stem}.sig")), sig.body())?;
    }
    println!(
        "Wrote openssl inputs for {} algorithms to {}",
        REQUIRED.len(),
        dir.display()
    );
    Ok(())
}

fn read(path: &Path) -> Result<Vec<u8>> {
    fs::read(path).with_context(|| format!("reading {}", path.display()))
}

fn write_new(path: &Path, bytes: &[u8]) -> Result<()> {
    fs::write(path, bytes).with_context(|| format!("writing {}", path.display()))
}

fn crypto(e: freenet_crypto::Error) -> anyhow::Error {
    anyhow::anyhow!("{e:?}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn core_release_keys_src() -> String {
        fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../core/src/bin/commands/update/release_keys.rs"),
        )
        .expect("read release_keys.rs")
    }

    #[test]
    fn domain_matches_the_verifier() {
        let src = core_release_keys_src();
        let expected = format!(
            "pub(crate) const MANIFEST_DOMAIN: &[u8] = b\"{}\";",
            std::str::from_utf8(MANIFEST_DOMAIN).unwrap()
        );
        assert_eq!(
            src.matches(&expected).count(),
            1,
            "release_keys.rs must declare exactly `{expected}`"
        );
    }

    #[test]
    fn required_set_matches_the_verifier() {
        let src: String = core_release_keys_src()
            .chars()
            .filter(|c| !c.is_whitespace())
            .collect();
        assert!(
            src.contains("pub(crate)constREQUIRED:[AlgId;2]=[AlgId::ED25519,AlgId::ML_DSA_87];"),
            "release_keys.rs REQUIRED must equal this tool's REQUIRED"
        );
    }

    #[test]
    fn placeholder_seeds_match_the_verifier_tests() {
        let src = core_release_keys_src();
        assert!(src.contains("const PLACEHOLDER_RELEASE_SEED: [u8; 32] = [0x52; 32];"));
        assert!(src.contains("const PLACEHOLDER_RECOVERY_SEED: [u8; 32] = [0x56; 32];"));
    }

    #[test]
    fn external_ed25519_assembly_verifies_and_a_wrong_one_does_not() {
        let seed = [9u8; 32];
        let payload = b"abc  release-signature-fixture-not-installable\n";
        // Ed25519 from a separate key, PQ from the seed: the release layout.
        let ed = SigningKeySet::from_seed(&[1u8; 32], &[AlgId::ED25519]).unwrap();
        let ed_sig = ed.sign(MANIFEST_DOMAIN, payload).unwrap();
        let ed_body = ed_sig.get(AlgId::ED25519).unwrap().body().to_vec();
        let ed_pub = hex::encode(ed.verifying_keys().get(AlgId::ED25519).unwrap().body());
        let keys = derive_keyset(
            &seed,
            &Ed25519Source {
                ed25519_pubkey_hex: Some(ed_pub),
                derive_ed25519: false,
            },
        )
        .unwrap();
        let sigs = sign(&seed, Ed25519Entry::External(ed_body.clone()), payload).unwrap();
        keys.verify(&REQUIRED, MANIFEST_DOMAIN, payload, &sigs)
            .unwrap();

        // A different PQ seed no longer matches the key set.
        let wrong = sign(&[10u8; 32], Ed25519Entry::External(ed_body), payload).unwrap();
        assert!(
            keys.verify(&REQUIRED, MANIFEST_DOMAIN, payload, &wrong)
                .is_err()
        );
    }

    #[test]
    fn ed25519_message_is_the_framed_message() {
        let msg = freenet_crypto::signed_message(MANIFEST_DOMAIN, AlgId::ED25519, b"x").unwrap();
        let mut expected = (MANIFEST_DOMAIN.len() as u32).to_be_bytes().to_vec();
        expected.extend_from_slice(MANIFEST_DOMAIN);
        expected.extend_from_slice(&[0x00, 0x01]);
        expected.push(b'x');
        assert_eq!(msg, expected);
    }

    #[test]
    fn seed_parsing_rejects_bad_input_without_echoing_it() {
        let err = parse_seed("zz").unwrap_err().to_string();
        assert!(!err.contains("zz"));
        let err = parse_seed(&"g".repeat(64)).unwrap_err().to_string();
        assert!(!err.contains("ggg"));
        assert_eq!(*parse_seed(&"01".repeat(32)).unwrap(), [1u8; 32]);
    }

    #[test]
    fn new_seed_refuses_to_overwrite() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("seed.hex");
        new_seed(&path).unwrap();
        let first = fs::read_to_string(&path).unwrap();
        assert_eq!(first.trim().len(), 64);
        assert!(new_seed(&path).is_err());
        assert_eq!(fs::read_to_string(&path).unwrap(), first);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }

    #[test]
    fn spki_lengths_are_well_formed() {
        let ed = spki_der(AlgId::ED25519, &[0u8; 32]).unwrap();
        assert_eq!(
            hex::encode(&ed[..12]),
            "302a300506032b6570032100",
            "Ed25519 SPKI must match the header the Docker key files use"
        );
        let ml = spki_der(AlgId::ML_DSA_87, &[0u8; 2592]).unwrap();
        assert_eq!(ml.len(), 4 + 2610);
        assert_eq!(&ml[..4], &[0x30, 0x82, 0x0a, 0x32]);
    }
}
