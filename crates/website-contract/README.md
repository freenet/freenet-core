# freenet-website-contract

**Superseded by the shared web container, [`contracts/web-container`](../../contracts/web-container/README.md).**
`fdev website init` no longer uses this contract. It stays, unchanged, for websites that were
published with it: `fdev website publish` still updates them, and `fdev website migrate` and
`forward` move them. Do not rebuild or replace the WASM.

Freenet contract for hosting signed, versioned static websites.

## WASM Binary Management

The compiled WASM is **committed** at `crates/fdev/resources/website_contract.wasm` and embedded
into `fdev` at compile time via `include_bytes!`. It is NOT recompiled when building fdev.

This ensures all installations of the same fdev version produce identical contract keys for the
same signing keypair.

### When to rebuild

If you change the contract source (`src/lib.rs`) or its dependencies, you must manually rebuild
and commit the updated WASM:

```bash
cargo build -p freenet-website-contract \
    --target wasm32-unknown-unknown \
    --release \
    --no-default-features \
    --features freenet-main-contract,contract

cp target/wasm32-unknown-unknown/release/freenet_website_contract.wasm \
    crates/fdev/resources/website_contract.wasm
```

**Changing the WASM changes all contract keys.** Existing websites published with the old WASM
would continue to work, but users could not update them with a new fdev version unless they use
`--contract-wasm` to specify the old WASM.

## Contract Design

- **State format:** `[metadata_len: u64 BE][CBOR metadata][web_len: u64 BE][website.tar.xz]`
- **Metadata:** version (u32) + Ed25519 signature over `version_bytes || archive_bytes`
- **Parameters:** 32-byte Ed25519 verifying key (determines contract key)
- **Validation:** signature verification, version-only-increases on update

## Known limitation: one version, one archive

Never sign two different archives at the same version. Peers that hold different archives at one
version refuse each other's copy, and their state summaries (which hold only the version) match, so
they stay split until a higher version is published. `fdev website` uses the current Unix time in
seconds as the version, so this takes two publishes whose clocks read the same second.

The tests in `crates/core/src/conformance/website_contract_tests.rs` record this behaviour against
the committed WASM. Fixing it changes the WASM, and so every contract key
([freenet/river#884](https://github.com/freenet/river/issues/884) reports the same defect in River's
copy of this contract).
