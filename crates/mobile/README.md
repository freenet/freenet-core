# freenet-mobile

An embedded Freenet node for iOS and Android apps, with [UniFFI](https://mozilla.github.io/uniffi-rs/latest/) Swift and Kotlin bindings.

| Module | What it holds |
| --- | --- |
| `node` | Start, stop, status, peer count and events. One coordinator runs every start and stop |
| `settings` | Host-supplied directories and the per-mode store layout; discards a persisted config written for another data directory, mode or gateway source |
| `key_store` | The app's Keychain or Keystore, holding the key to the node's secrets in place of a file beside them |
| `client` | Put, get, update and subscribe for custom Swift and Kotlin screens |
| `bundle` | Host-served web bundles checked against a per-file SHA-256 manifest |
| `bundle_server` | Serves a bundle on loopback, because Core refuses a WebSocket from an app's own URL scheme |
| `prompts` | Permission prompts for the host's own UI |
| `bridge` | The WebView JSON bridge, handled here so iOS and Android answer every message the same way |
| `conformance` | The Wasm backend suite, run on the device |
| `fixtures` | Shared protocol fixtures compared with desktop values |
| `metrics`, `json` | Memory, CPU, storage and peer-traffic measurements, and JSON forms of the reports |

How the node runs:

- One process-wide Tokio runtime; the node is built inside it. Nothing installs a signal, panic or abort handler, and stopping is an explicit call.
- The client API listens on `127.0.0.1`, on the preferred port when it is free and any free port otherwise. `NodeInfo` reports the port the node got.
- A bundled page loads from `BundleServer`, whose origin the node trusts. Hosts stop the server when the app goes to the background and start it when it returns. A start can return another origin, so load the URL it returned and rebuild the bridge for it.
- `set_prompt_listener` reports the permission prompts delegates raise, and `answer_prompt` answers them. Without a listener only pages the node serves show them, and unanswered ones expire after a minute. A page the node serves shows prompts itself, so show a native one only while no such page is on screen.
- *Local* mode is an isolated node with no peers, for fixtures and offline use. *Network* mode joins through gateway overrides or the public gateway index.
- iOS runs Wasm through wasmtime's Pulley interpreter; Core refuses Cranelift there.

## Build and test

```bash
cargo test -p freenet-mobile
```

Generate bindings from a built library:

```bash
cargo run -p freenet-mobile --features bindgen-cli --bin uniffi-bindgen -- generate --library target/release/libfreenet_mobile.dylib --language swift --out-dir out
```

## Examples

| Example | Use |
| --- | --- |
| `generate_fixtures` | Writes the desktop protocol fixture values that device runs compare with |
| `isolated_gateway` | An isolated test network on this computer, preloaded with contracts, for phones to join |
| `fetch_contract` | Reads a contract such as River's website container from the public network, read-only |
| `bundle_manifest` | Writes `manifest.json` for a web bundle directory |

## The fixture contract

`fixtures/backend-conformance.wasm` is `tests/test-contract-backend-conformance` built for release. Rebuild it after changing that crate:

```bash
crates/mobile/fixtures/build.sh
```
