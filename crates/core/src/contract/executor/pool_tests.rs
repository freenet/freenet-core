//! Tests for the contract executor module.

mod applied_payloads_tests;
mod conformance_tests;
mod delegate_notification_tests;
#[cfg(feature = "wasmtime-backend")]
mod delegate_notification_wasm_tests;
mod disk_budget_gate_tests;
mod identical_input_probe_tests;
mod merge_rejected_tests;
mod no_change_validation_tests;
mod non_idempotent_detector_tests;
mod params_bound_tests;
#[cfg(feature = "wasmtime-backend")]
mod params_integrity_wasm_tests;
mod related_contract_tests;
mod runtime_pool_tests;
mod sampled_probe_tests;
mod subscriber_limit_tests;
mod subscriber_stress_tests;
mod summarize_delta_cache_tests;
mod update_validates_tests;
#[cfg(feature = "wasmtime-backend")]
mod update_validates_wasm_tests;
#[cfg(feature = "wasmtime-backend")]
mod wasm_conformance_tests;
