# Demand-driven hosting: eviction & retention (piece A)

Design resolved 2026-06-30; eviction model settled 2026-07-06/08. Tracker:
freenet/freenet-core#4642. Invariants: `.claude/rules/hosting-invariants.md`.
Canonical intent and rationale: `docs/design/demand-driven-hosting.md`.

## Goal
A peer hosts the contracts it is most likely to be asked for, within a budget sized by its own scarcest resource.

## Design principles
- **Instrumentation is horizontal.** Every piece of this redesign ships with the telemetry needed to observe its OWN behavior in production. This is a PR acceptance criterion: a feature PR that adds a mechanism but no instrumentation for it gets bounced in review. Rationale: the behavior here is emergent and resource-dependent, so it cannot be fully tested pre-production, so production telemetry IS the validation instrument and it must grow WITH each piece rather than being deferred to a later "observability" PR. (This is why A1, telemetry, is the foundational sub-PR.)
- **Telemetry shape: per-node aggregate scalars/rates only.** Emit resource/behavior metrics as per-node aggregate scalars and rates carried on the existing periodic snapshot. NEVER per-contract or per-request event streams, because nova ingests the whole fleet and a per-contract/per-request stream multiplied across every peer is an ingestion DoS on the collector.

## Eviction (unified 5-axis resource-aware hosting decision, #6636)
Hosting retention and transit offer admission are governed by one unified multi-resource optimization decision (`ring/hosting/decision.rs` and `ring/hosting/estimators.rs`), replacing the separate legacy triggers (byte-budget LRU, 150s-debounced resident-overhead rate-capped eviction, 7-day idle-TTL with closer-co-host quorum, `#4861` cost-pressure eviction + binary quarantine, the unwired `MemoryPressure::Overflow` valve, and the dormant MAD governance reaper).

- **Objective.** Each hosted contract's expected retrievability loss if dropped is `B_i = lambda_i * (1 - P_alt(d_i))`, where `lambda_i` is the discounted Gamma-Poisson posterior read rate (`H = 4 days`, separating local client+delegate reads from transit reads with online empirical-Bayes negative-binomial MoM priors) and `P_alt(d_i)` is the monotone non-decreasing PAV alternative-retrievability curve fitted from unbiased `!was_hosted` forwarded-GET outcomes and evaluated with prequential Brier skill (`SkillTracker`).
- **Five resource ceilings.** An 8-pass coordinate-ascent Lagrangian dual computes non-negative shadow prices `p_r >= 0` across five ceilings: disk state bytes (`disk_budget - wasm_bytes - compile_cache_bytes`, fixing `#5652`), resident memory overhead (`1/8` of host/cgroup memory limit, `#5647`, with `--hosting-mem-share` retired as a hidden no-op), update CPU rate, broadcast fan-out bandwidth rate (wired live to `LiveBandwidthControl`), and broadcast update message rate.
- **Zero slack eviction.** When all five ceilings have headroom, all shadow prices are `0.0` and zero contracts are evicted.
- **Subscription-first tiering.** Unsubscribed contracts (Tier 0) are always evicted before downstream-subscribed contracts (Tier 1), which are always evicted before locally-subscribed contracts (Tier 2). Within a tier, victims are ordered ascending by net score `B_i - sum_r p_r * C_{i,r}` with deterministic `recency_seq` and key-bytes tiebreaks.
- **Transit offers (`AdmissionPolicy::Offer`, `#4735`).** Non-terminus transit PUT hops and non-subscribing transit GET return paths evaluate `evaluate_offer` before storing: they admit under slack or when strictly beating Tier 0 victims, never displacing subscribed incumbents or higher-value Tier 0 incumbents. Recently evicted contracts' ongoing CPU/bandwidth/message costs are remembered in a bounded decaying LRU (`PostEvictionCostHistory`, cap 1024, `H = 4 days`) so storm contracts re-offered on transit are priced honestly without a binary quarantine.
- **Disk-sized default state budget.** Contract state lives on disk, not in RAM. When no explicit `--max-hosting-storage` cap is set, the state budget tracks available disk capacity (`hosting_disk_pct` of reachable disk up to `max_hosting_disk`, minus WASM and compile-cache usage), while in-RAM hosting overhead is bounded independently by the resident memory axis. `max_hosting_disk` defaults to 5 GiB on a desktop peer and 32 GiB on a gateway or hosted server; a desktop peer's persisted 32 GiB default (written by every release through 0.2.174) is re-derived on upgrade. Downward shrinks of the disk-derived eviction ceiling are debounced across 3 sweep ticks (~3 min) so brief third-party disk dips do not trigger mass eviction. A node holding more than its new budget (an upgrade to the lower desktop default, an operator lowering the cap) sheds the excess a pace step per sweep (`paced_state_budget`: 1/32 of hosted bytes, at least 128 MiB, ~3% a minute), lowest-value copies first, while pre-write admission for state allows current usage plus 256 MiB so writes keep working (WASM admission keeps the real disk budget). Only a shrink that a configured cap drives is paced: a drop caused by free disk shrinking, or any shrink with under 1 GiB free, is shed at once. A budget held at startup because the restored set exceeds it is paced down by the sweep even if no disk recompute ever runs. Otherwise pre-write admission remains immediate, and under sustained tight-disk pressure oldest-used on-disk Wasmtime compile-cache artifacts are reclaimed down to a 32 MiB floor before hosted contract state is squeezed.

## Telemetry
- Per-node aggregate gauges on `RouterSnapshotInfo` (mirroring unified total, resident-memory, and ongoing-cost evictions onto existing fields; retired legacy counters remain `Option<u64>` `None` for 1-release positional bincode wire compatibility).
- OTel provider-closure observable gauges (`freenet.hosting.shadow_price`, `freenet.hosting.evictions`, `freenet.hosting.offer_declined`, `freenet.hosting.alt_retrievability.skill`, `freenet.hosting.alt_retrievability.samples`).
- Bounded in-memory eviction and forwarded-GET observation buffers (`ring/hosting/observation.rs`).

## Validation
Sim health metrics (subscribe/GET success, tree formation, time-to-first-op) + a check that a real-demand contract (e.g. a River room) is NOT evicted ahead of junk (the #4338 miscalibration test).

[AI-assisted - Claude]
