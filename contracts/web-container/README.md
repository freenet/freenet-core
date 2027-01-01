# Freenet web container

The contract that serves web apps and websites on Freenet. It replaces four separate copies, whose
sites were signed with one Ed25519 key: `fdev`'s `website-contract` and those of River, Mail and
Raven. `fdev website` is its signing tool
([how to use it](../../crates/fdev/README-FULL.md#publishing-a-website-or-web-app)).

The state format, the signatures and the rule for which release wins are described in, and
implemented by, [`format.rs`](../../crates/fdev/src/web_container/format.rs). `fdev` and this
contract compile the same file.

## Design

- **The address does not depend on the current keys.** The parameters hold the 32-byte hash of the
  site's *first* key set. The keys themselves are in the state. All of the first keys can sign a
  numbered *key change* that names new ones, and the address stays the same.
- **Every key in a set must sign.** `fdev` makes sets of Ed25519, ML-DSA-65 and SLH-DSA-SHA2-128s, so
  a forger has to break all three. The contract also accepts ML-DSA-87, and any set with at least one
  post-quantum key, so if an algorithm is broken or too costly, owners can stop signing releases with
  it by a key change, without a new contract. The first keys still sign every key change, all of them.
- **Only the owner can change a byte.** The release signatures cover all of the metadata before them,
  including the signatures on the key change.
- **Nodes always agree.** Releases have a total order: key change number, version, hash. An older
  release is ignored without an error. The state summary holds all three, so two nodes with different
  releases of one version notice and repair it. The older contracts did not
  ([freenet/river#884](https://github.com/freenet/river/issues/884)).

The first keys can never be replaced as the root of the site: whoever has all of them controls it.
That is why `fdev website change-keys` moves them to a file to keep offline.

## The WASM is frozen

`crates/fdev/resources/web_container.wasm` is committed and embedded in `fdev`. **Its hash is part of
every site's address.** Once a release has shipped it, never replace it: every site would move, and
their owners would have to publish again and forward the old address.

So that nothing changes it by accident, this crate is its own workspace, with its own `Cargo.lock`
and `rust-toolchain.toml`. Do not update them, or edit `src/lib.rs` or `format.rs` (even a comment
moves line numbers, which are in the WASM). A change that is really needed belongs in a new contract
next to this one, with a migration.

`scripts/build-web-container.sh --check` builds the contract and compares it with the committed file.
CI runs it on every change to them. The build gives the same bytes in any directory on x86-64 Linux.
Before the first release, run the script without `--check` to replace the file, and update the hashes
in `crates/fdev/src/web_container/tests.rs`.

The tests are there too. They run the committed WASM on the node's own runtime.
