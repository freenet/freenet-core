---
paths:
  - "**/*.rs"
---

# Code Style Rules

## Trigger-Action Rules

### WHEN writing a new module

```
1. Use the new-style module layout: foo.rs + foo/ directory
   → NEVER create foo/mod.rs — use foo.rs as the module root instead
   → Exception: tests/common/mod.rs (Rust test helper convention)
   → Exception: src/bin/*/mod.rs (Cargo treats src/bin/*.rs as binaries)
   → Exception: benches/*/mod.rs (Cargo treats benches/*.rs as bench binaries)

2. Order contents as:
   mod declarations → imports → types → trait impls → functions

3. Group imports:
   std:: → external crates → crate::

4. Check: Is this in crates/core/?
   → YES: See .claude/rules/testing.md for DST requirements
```

### WHEN handling errors

- **Production code: avoid `.unwrap()`.** Use explicit `match`/`if let` and propagate.
  Where a call is infallible by construction, say why in a comment - the codebase has
  such cases, and an unexplained `.unwrap()` is indistinguishable from an oversight.
- **Test code: `.unwrap()` and `.expect("reason")` are fine.**
- Use `thiserror` for custom error types.
- **Code that runs in the node, its run-wrapper or the updater writes to stderr with
  `stderr_line!`, never `eprintln!`.** `eprintln!` panics when the write fails (full
  disk, closed pipe), which replaces the exit code the supervisor acts on with 101.

### WHEN writing async code

```
Need to wait on multiple futures?
  → Use tokio::select!, not sequential .await

Need shared state across tasks?
  → Prefer channels (mpsc, oneshot) over Arc<Mutex<>>

Need a channel for notifications, events, or responses?
  → ALWAYS use bounded channels: mpsc::channel(N), NOT unbounded_channel()
  → In non-async contexts (inside executor checkout), use try_send() not send().await
  → Drop messages when full (lossy) rather than blocking or growing unboundedly
  → unbounded_channel() is only acceptable for internal control flow where the
    sender count is statically known and bounded (e.g., handler event loops)

NEVER use .send().await in event loops or recv loops.
  → See .claude/rules/channel-safety.md for full rules and incident history.
  → Use try_send() or tokio::time::timeout() instead.

NEVER create a bounded channel whose receiver is unused.
  → .send().await blocks forever once the buffer fills.

Is cancellation possible?
  → Document cancellation safety in function docs

Need a shared HashMap across threads/tasks?
  → Use DashMap, NOT Arc<RwLock<HashMap<_, _>>> or Arc<Mutex<HashMap<_, _>>>
  → DashMap provides fine-grained per-shard locking: concurrent reads/writes
    to different keys proceed in parallel instead of serializing on a global lock
  → Only exception: when you need to atomically read-modify-write across
    MULTIPLE keys in a single transaction. In that case document why DashMap
    is insufficient and a global lock is required.
```

### WHEN adding per-key collections, per-client tracking, or fan-out patterns

```
NEVER use unbounded per-key collections for data that external
actors (clients, network peers) can influence.

1. Per-key collections (subscribers per contract, peers per resource)
   MUST have a maximum size enforced at insertion time.
   → Return an error or false so callers know registration was rejected

   BUT: how you enforce it depends on whether entries are REFRESHED BY
   ORDINARY USE. Get this wrong and the bound starves newcomers forever.

   → Entries that only AGE OUT (a TTL nothing resets): reject new
     entries at the cap. Incumbents roll off on their own, so a
     newcomer's wait is bounded.

   → Entries REFRESHED ON EVERY USE (a `last_seen`/`last_refill` stamp
     that ordinary traffic restamps): reject-at-cap is WRONG — you MUST
     EVICT the least-recently-used entry instead. A busy entry refreshes
     its own TTL forever, so the cap is held permanently by whoever got
     in first and stayed active, and every newcomer is refused with no
     recovery path. That is the permanently-refreshable GC exemption
     AGENTS.md forbids, and this rule's earlier "reject new entries when
     the limit is reached" wording is what produced it.

     #4981: the UPDATE limiter's 16,384 `(sender, contract)` slots were
     held by whoever got in first, and every new pair's UPDATE was
     silently dropped — and dropped at `debug!`, which
     `release_max_level_info` compiles out, so a production node
     discarding legitimate relayed traffic left no greppable evidence.
     Fixed in #4997 by LRU eviction.

     Two things that make eviction safe rather than a new hole:
       a. Eviction can remove an incidental ceiling. If refusing-at-cap
          was also (accidentally) throttling attacker-chosen keys, you
          need an explicit replacement — #4997 added a per-sender
          new-pair token bucket, charged BEFORE any slot is reserved so
          a throttled peer cannot evict anyone on its way to refusal.
       b. The scan is linear in the cap and cannot run under a shard
          guard. Evict a BATCH, not one entry, or a persistently-full
          map means a full scan per admission on the receive path.

   → Whichever you pick, saturation must be visible in RELEASE builds:
     `info!` or a counter, never `debug!` alone.

2. Per-client/per-peer resource counts MUST be bounded.
   → A single client must not hold unbounded subscriptions across all keys
   → A single peer must not register unbounded interest across all contracts

3. Fan-out patterns (one event → N recipients) MUST cap the cost.
   → Cap expensive per-recipient work (e.g., WASM calls) to a fixed limit
   → Fall back to cheaper alternatives (e.g., full state vs computed delta)
   → Log warnings when fan-out exceeds a threshold

4. A cap on the ENTRY COUNT is not a cap on BYTES when the VALUE is
   contract- or peer-controlled and variable-size.
   → Multiply the count cap by the largest value the other side may send.
     `StateDelta`/`StateSummary`/`WrappedState` reach MAX_STATE_SIZE (50 MiB),
     so a "bounded" 1024-entry cache is a ~51 GiB worst case (#4805).
   → Reuse crate::util::byte_bounded_lru::ByteBoundedLruCache (count target
     for coverage + hard byte budget + per-entry overhead floor); do not
     hand-roll byte accounting a third time (#4804 wrote it, #4805 shared it)
   → Name any new cache byte budget in
     contract::executor::declared_cache_ceiling (test-only since #5647).
     Each memory consumer has its own byte budget; the test
     ring::hosting::cache::tests::declared_caches_plus_hosting_budget_leave_room_for_the_runtime
     checks that the declared caches plus the hosting budget stay within 75%
     of the memory limit at the shipped shapes, so an unnamed budget is
     memory that check never sees. Naming is pinned by TWO tests that catch
     OPPOSITE things, and citing only the first is how a reader ends up
     trusting the weaker one: declared_cache_ceiling_names_every_budget
     validates a hardcoded list, so it catches a summed budget being
     REMOVED and cannot catch one being ADDED, which is the case that
     matters for a new budget. declared_cache_ceiling_discovers_every_budget
     walks the crate for budget-shaped declarations and requires each to be
     summed or listed in NOT_SUMMED with a written reason. Both read the
     LABELS of declared_cache_ceiling_terms rather than scraping source
     text, because a name occurring in the function body does not mean its
     value entered the total.

WHY: Unbounded collections are amplification vectors.
An attacker who can register N subscribers or open N channels can
multiply the cost of every state update by N, exhausting memory,
CPU (WASM execution), and executor time. Per-key caps prevent
amplification; per-client caps prevent resource spreading attacks.

See: executor.rs constants (MAX_SUBSCRIBERS_PER_CONTRACT,
MAX_HOSTED_SUBSCRIBERS_PER_CONTRACT, SUBSCRIBER_NOTIFICATION_CHANNEL_SIZE,
MAX_DELTA_COMPUTATIONS_PER_FANOUT, FANOUT_WARNING_THRESHOLD,
HOSTED_FANOUT_WARNING_THRESHOLD, MAX_SUBSCRIPTIONS_PER_CLIENT)
and hosting.rs (MAX_DOWNSTREAM_SUBSCRIBERS_PER_CONTRACT)
```

### WHEN using `biased` in `tokio::select!`

**Unguarded `biased;` select is banned.**

```
BEFORE adding `biased;` to a select loop:

1. Document WHY biased ordering is needed
2. Document WHICH arm could starve under load
3. MUST enforce a per-iteration cap on high-throughput arms
   (e.g., process at most N items then yield to other arms)
4. Review ALL arms for cancellation safety:
   → Work that must not be cancelled belongs outside select or in tokio::spawn

WRONG:
  loop {
      tokio::select! { biased;
          packet = inbound.recv() => process(packet),  // Starves everything below
          _ = outbound_flush() => {},
          _ = maintenance_tick() => {},
      }
  }

CORRECT:
  loop {
      tokio::select! { biased;
          packet = inbound.recv() => {
              process(packet);
              // Cap: process at most 64 packets before yielding
              for _ in 0..63 {
                  match inbound.try_recv() {
                      Ok(p) => process(p),
                      Err(_) => break,
                  }
              }
          },
          _ = outbound_flush() => {},
          _ = maintenance_tick() => {},
      }
  }
```

**Audit targets:** `grep -r "biased;" crates/core/src/` — verify each site has per-iteration caps and cancellation-safety documentation.

### WHEN introducing numeric thresholds or limits

```
Does this threshold relate to a configurable value (min_connections, max_connections, etc.)?
  → YES: Derive from that config value, NEVER hardcode a number
  → NO: Define as a named constant with a comment explaining the choice

WRONG:
  const BOOTSTRAP_THRESHOLD: usize = 4;  // Magic number, breaks when config changes

CORRECT:
  let threshold = connection_manager.min_connections;  // Tied to config

WHY: Hardcoded thresholds silently break when the related configuration
changes. A hardcoded 4 caused nodes to plateau far below min_connections=10+
for 9 months because the threshold didn't scale with the config.

See: issue #3414 — BOOTSTRAP_THRESHOLD=4 vs min_connections
```

### WHEN spawning tasks with `GlobalExecutor::spawn`

**No fire-and-forget spawns for critical tasks.**

```
Is this a task that must run for the node's lifetime?
  → YES: Register its JoinHandle with BackgroundTaskMonitor
  → NO: Fire-and-forget is acceptable for short-lived work

Is this sending a registration or critical message?
  → Use send() with timeout, NOT try_send()
  → try_send() silently drops when channel is full → user-visible failures

Does this task serve multiple clients?
  → MUST isolate per-client errors
  → One client disconnecting must NOT crash the task for all clients

Does this match expression classify outcomes for metrics/telemetry?
  → MUST NOT use catch-all `_ =>` arms
  → Prefer exhaustive matching so new variants are explicitly handled

WRONG:
  let _handle = GlobalExecutor::spawn(critical_task());  // Handle dropped!

CORRECT:
  let handle = GlobalExecutor::spawn(critical_task());
  monitor.register("task_name", handle);
```

### WHEN writing retry/backoff loops

```
DO NOT hand-roll exponential backoff logic.
  → USE: TrackedBackoff<K> from crate::util::backoff for per-key tracking
  → USE: ExponentialBackoff from crate::util::backoff for stateless delay calc
  → See also: ConnectionBackoff (ring/), PeerConnectionBackoff (ring/)

TrackedBackoff<K> provides:
  - Per-key failure counting with record_failure(key) / record_success(key) / record_success_with_decay(key)
  - Automatic exponential delay: base * 2^failures, capped at max
  - LRU eviction when max_entries exceeded
  - remaining_backoff(key) → Option<Duration>
  - is_in_backoff(key) → bool
  - cleanup_expired() for periodic GC

Example:
  use crate::util::backoff::{ExponentialBackoff, TrackedBackoff};

  let config = ExponentialBackoff::new(
      Duration::from_millis(100),  // base delay
      Duration::from_secs(5),      // max delay
  );
  let mut tracker: TrackedBackoff<PeerId> = TrackedBackoff::new(config, 64);

  // On failure:
  tracker.record_failure(peer_id);

  // Before retry:
  if let Some(delay) = tracker.remaining_backoff(&peer_id) {
      tokio::time::sleep(delay).await;
  }

  // On success:
  tracker.record_success(&peer_id);

All retry/backoff loops MUST apply random jitter:
  → At least ±20% of the interval to prevent thundering herd

Backoff sleeps MUST be interruptible:
  → Use tokio::select! to race sleep against cancellation signal
  → Plain tokio::time::sleep() in retry loop is PROHIBITED unless <1s

WRONG:
  loop {
      if try_connect().is_ok() { break; }
      tokio::time::sleep(backoff).await;  // Not interruptible!
      backoff *= 2;
  }

CORRECT:
  loop {
      if try_connect().is_ok() { break; }
      let jittered = backoff.mul_f64(GlobalRng::random_f64_range(0.8, 1.2));
      tokio::select! {
          _ = tokio::time::sleep(jittered) => {},
          _ = cancel.notified() => break,
      }
      backoff = (backoff * 2).min(max_backoff);
  }
```

### WHEN you need time/rng/sockets in `crates/core/`

DST requirements (TimeSource, GlobalRng, Socket trait) are canonical in
`.claude/rules/testing.md` — see "When writing new code in `crates/core/`".
Two narrow, deliberate exceptions to the TimeSource/GlobalRng rule exist and
are documented here because they don't live anywhere else:

#### Exception: real wall-clock comparison against `boot_time::Instant`

There is exactly **one** legitimate reason to reach for real wall-clock
time in `crates/core/` rather than `TimeSource`: detecting OS
suspend/resume by comparing `boot_time::Instant` (CLOCK_BOOTTIME, advances
during suspend) against a monotonic wall clock that does not advance
during suspend. `TimeSource` returns simulation time in test builds and
would never reflect a real suspend, so it is the wrong abstraction for
this specific use case.

When you have this exact need:

1. Alias the type at the `use` line so the rule-lint grep does not trip:
   ```rust
   use std::time::Instant as WallClockInstant;
   ```
2. Add a load-bearing comment on the `use` line explaining *why* the
   exception is correct (cite the specific suspend-detection use case —
   a generic "we need wall clock" justification is not sufficient).
3. Use `WallClockInstant::now()` at the call sites.
4. Keep the clock samples back-to-back with no intervening `.await`, so
   the two clocks measure the same window.

See `crates/core/src/ring.rs::connection_maintenance` for the canonical
example (the `classify_suspend_jump` helper and its rustdoc). Do not
add new call sites for any other purpose — every other "I need real
time" urge in `crates/core/` should still go through `TimeSource`.

#### Exception: `tokio::time::Instant` in the client API's HTTP layer

Request state that lives only in the HTTP handlers under
`crates/core/src/server/client_api/` (the native app grant requests in
`app_grants.rs`, and the delegate permission prompts in
`contract/user_input.rs` they mirror) and `crates/core/src/server/custom_domains/`
(its DNS caches and certificate budget, which only HTTP requests drive), and the
WebSocket connection state in `crates/core/src/client_events/websocket.rs` and
`chunk_reassembly.rs`, may read
`tokio::time::Instant` directly instead of `TimeSource`. The simulation harness does not drive these routes,
and tokio's clock is what their tests pause and advance
(`#[tokio::test(start_paused = true)]`, `tokio::time::advance`), so they stay
deterministic. Say so in a comment where the clock is read. This does not
extend to anything the simulation runs: operations, routing, transport and the
contract executor still go through `TimeSource`.

#### Exception: `OsRng` for cryptographic key / nonce generation

The other legitimate reason to bypass `GlobalRng` in `crates/core/` is
cryptographic key material (AEAD keys, AEAD nonces, signing keys,
ephemeral DH secrets, etc.). Cryptographic randomness MUST come from
the OS entropy pool (`/dev/urandom`-equivalent), not from a
deterministic simulation RNG: a `GlobalRng` seed leak would compromise
every key derived from it, and tests that fix the seed for
reproducibility would produce on-disk ciphertexts that any reader of
the test source could decrypt.

When you have this exact need:

1. Use `chacha20poly1305::aead::OsRng` (or another `RngCore`-implementing
   wrapper over the OS entropy pool — `rand::rngs::OsRng` works too).
2. Restrict the call site to code that runs at node startup or
   one-shot key generation paths — NEVER inside per-request hot loops
   or anything the simulation harness would expect to control.
3. Add a load-bearing comment on the helper function explaining *why*
   `OsRng` is correct here (cite cryptographic-key-material reason —
   a generic "we need randomness" justification is not sufficient).

Canonical examples:

- `crates/core/src/config/secret.rs::generate_cipher_key` — generates
  the per-node XChaCha20-Poly1305 cipher seeded at first start.
- `crates/core/src/wasm_runtime/secrets_store/store.rs::store_secret` —
  generates a fresh per-write AEAD nonce.

Do not add new `OsRng` call sites outside of crypto key/nonce
generation. Every other "I need randomness" urge in `crates/core/`
should still go through `GlobalRng`.

### WHEN adding a persisted config field

A field serialized into `config.toml` MUST also be merged back from the
file into `ConfigArgs` in `ConfigArgs::build()`. Forgetting this is a
recurring, silent bug: the value is written but ignored on the next
flag-less restart and reverts to its default. This caused #3890
(allowed-host/CIDR) and #4275 (is_gateway, bandwidth limits, ...).

The guard test
`config::tests::all_persisted_config_fields_round_trip_through_build`
destructures every persisted config struct with no `..`, so a new field
fails to COMPILE there until you classify it:

  - operator-configurable → add a `get_or_insert` merge line in
    `build()`, plus a non-default seed value and an `assert_eq!` in the
    guard (so the round-trip is actually exercised).
  - not config (peer_id, gateways, secret key material, derived/runtime
    fields) → bind it to `_` in the guard with a one-line reason.

**Give it a kebab-case TOML key.** A new field has no released spelling to
be compatible with, so name it `#[serde(rename = "my-new-key")]` from the
start. Do NOT add a field whose key is the bare `snake_case` field name —
that is how `bandwidth_limit` ended up next to `total-bandwidth-limit` with
no way to guess which was which (#5124).

Every `config.toml` key is ALSO accepted hyphenated, via
`#[serde(alias = "...")]` on the ones a release already shipped underscored,
listed in `config::CONFIG_KEY_SPELLINGS`. (`gateways.toml` gets the same
treatment for `public_key`; its guards do not extend there, because
`Config::gateways` is `#[serde(skip)]`.)

Two tests guard this, and it is worth knowing what each can and cannot see:
`every_emitted_config_key_is_also_accepted_in_kebab_case` round-trips the
serialized output, so it catches a missing alias only when the lost value
differs from the field's fallback; the set-equality check in
`emitted_config_toml_keys_keep_their_released_spelling` catches a new
underscored key whatever it was seeded with, as long as the field is always
emitted. **Seed a new field to a NON-DEFAULT value** in
`config::tests::config_with_every_field_seeded` — an `Option` left `None`
emits no key and is invisible to both.

### WHEN a release stops writing a default-valued key: bump `config-format`

`config.toml` carries `config-format` (`config::CONFIG_FORMAT`; a file
without it is `LEGACY_CONFIG_FORMAT`, 1). It exists because releases before it
wrote every key, so a saved value equal to the old default could not be told
apart from an operator's choice (format 2 made `compile-isolation` written
only when chosen, and reads a format-1 `off` as unset; format 3,
`PRESENCE_CONFIG_FORMAT`, does the same for every key, see the next section).

  - Bump `CONFIG_FORMAT` when a release stops writing a key whose saved value
    was only the default. Since format 3 no key is written as a default, so
    this should be rare.
  - Key the migration on a FIXED bound naming the formats that wrote the
    ambiguous value (`== LEGACY_CONFIG_FORMAT`, or `< PRESENCE_CONFIG_FORMAT`
    for "every format that wrote every key"), never on the moving
    `< CONFIG_FORMAT`: the next bump would otherwise reinterpret files that
    already tell a choice apart.
  - A release from before format 2 drops `config-format` when it rewrites the
    file, so a rollback and re-upgrade reads the file as format 1 again. Say
    what that does to your migration where you document it.

### WHEN changing a setting's default

From `config::PRESENCE_CONFIG_FORMAT` (3, #6675) `build()` writes a setting to
`config.toml` only when it was chosen (present in the file, or from the CLI or
environment with a value other than the default) or the file cannot parse
without it. A missing setting takes the default of whichever release reads the
file, so a new default reaches every node whose file was written in format 3
or later, and a rolled-back release runs its own defaults. You need nothing
more for those.

  - Files below format 3 (every file a release before it wrote, and every file
    an older release rewrites after a rollback, since it drops
    `config-format`) hold every setting. A setting there holding TODAY's
    default reads as unset and is left out of the rewrite; one holding an OLD
    default reads as a choice. If your change makes a value such files hold
    stop being the default, add a `config::STALE_DEFAULTS` entry keyed on
    `ctx.format < PRESENCE_CONFIG_FORMAT` (and the role, if the old default
    depended on it).
  - If the new default depends on the role or on another setting, it is not
    the serde default: list it in `config::resolved_defaults`.
    `a_fresh_node_writes_only_required_and_derived_settings` fails until you
    do, because the node then writes it.
  - **Rollback-safety exception (privacy/opt-in flips):** if flipping a
    default from `true` to `false` means a crash-loop rollback to the
    immediately-previous binary would silently re-enable the old behavior
    when the key is omitted (e.g. `telemetry-enabled` in 0.2.178, #6516),
    always write the key in the flip release and list it in
    `WRITTEN_WITHOUT_A_CHOICE`. That exception can be removed one release
    later once rollback can no longer restore a default-on binary. Also add
    a `STALE_DEFAULTS` entry for any pre-format-3 default that should
    re-derive (e.g. `telemetry-enabled = true` without `telemetry-prompted`,
    or legacy plain-HTTP `telemetry-endpoint` values).

### NEVER change the key an EXISTING field is written under

Not in the same release you start accepting the new one. Crash-loop
auto-rollback (#4073, `bin/commands/rollback.rs`) reinstalls the
*immediately-previous* binary when a freshly-updated node crashes during
probation. `config.toml` is rewritten on the first boot after an update, so
a rewrite in a spelling the previous release cannot parse makes the
rolled-back binary exit 1 on `missing field ...` — and rollback does not
fire twice, so the node stays down until an operator hand-edits the file.
The brick-safety mechanism becomes the brick.

The emitted spelling may only move once every release rollback could restore
already accepts the new one, i.e. one full release later. `config::tests::
emitted_config_toml_keys_keep_their_released_spelling` fails if the emitted
format moves; read its rustdoc before touching it. Renaming the remaining
underscored keys this way is #5130.

### WHEN writing documentation

```
Is this a public API?
  → Add /// doc comment with:
    - One-line summary
    - # Example section for complex functions
    - # Panics section if it can panic
    - # Errors section if it returns Result

Is this implementation logic?
  → Comment explains WHY, not WHAT
  → If code needs a WHAT comment, refactor for clarity instead
```

### BEFORE submitting code

```
1. Run: cargo fmt
2. Run: cargo clippy -- -D warnings
3. Fix all warnings (CI uses -D warnings — any warning is a build failure)
```
