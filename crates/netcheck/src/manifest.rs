//! Persistent record of previous runs' contracts, used to pick the
//! retention re-GET targets (24h / 48h / 7d / 15d windows).

use std::path::Path;

use anyhow::{Context, Result};
use freenet_stdlib::prelude::ContractInstanceId;
use serde::{Deserialize, Serialize};

/// Runs older than this are pruned; keeps the manifest a few entries long.
/// Must exceed the widest retention window (`15d` max bound = 372h = 15.5d).
const KEEP_SECS: u64 = 16 * 24 * 3600;

/// Retention windows: newest run whose age falls inside the range is re-GET.
/// Ranges allow slack around the nominal nightly cadence (-4h/+6h for 24h/48h,
/// +/-12h for 7d/15d) so cron jitter does not silently drop a window. The
/// 7d -> 15d interval leaves contracts untouched for 8 days (192h), clearing
/// the 7-day idle-TTL plus 6-minute confirmation window with ~24h of margin.
pub(crate) const WINDOWS: &[(&str, u64, u64)] = &[
    ("24h", 20 * 3600, 30 * 3600),
    ("48h", 44 * 3600, 54 * 3600),
    ("7d", 156 * 3600, 180 * 3600),
    ("15d", 348 * 3600, 372 * 3600),
];

#[derive(Serialize, Deserialize, Default)]
pub struct Manifest {
    pub runs: Vec<RunRecord>,
}

#[derive(Serialize, Deserialize)]
pub struct RunRecord {
    pub run_id: String,
    /// Unix epoch seconds of the run's PUT phase.
    pub timestamp: u64,
    pub contracts: Vec<ContractRecord>,
}

#[derive(Serialize, Deserialize)]
pub struct ContractRecord {
    pub id: ContractInstanceId,
    pub label: String,
    pub size: usize,
    /// blake3 of the PUT state; retention GETs verify against this.
    pub state_hash: String,
    /// When `Some(window)`, this contract is part of an untouched durability
    /// cohort (#6636) and must only be fetched once when `window` matches
    /// (never at 0h or earlier windows).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub untouched_window: Option<String>,
    /// True once this untouched durability cohort contract has been scheduled
    /// for its one-shot retention fetch, so overlapping runs inside the same
    /// retention window never fetch it a second time and warm its replicas.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub untouched_consumed: bool,
}

impl Manifest {
    /// Read the manifest, treating a missing file as an empty one: the
    /// first night has no history to load.
    pub fn load(path: &Path) -> Result<Self> {
        match std::fs::read(path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .with_context(|| format!("parsing manifest {}", path.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(e) => Err(e).with_context(|| format!("reading manifest {}", path.display())),
        }
    }

    /// Write via a temp file and rename, so an interrupted run cannot leave
    /// a truncated manifest behind and lose every retention target.
    pub fn save(&self, path: &Path) -> Result<()> {
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, serde_json::to_vec_pretty(self)?)?;
        std::fs::rename(&tmp, path)?;
        Ok(())
    }

    /// Newest run per retention window, oldest window first.
    pub fn retention_targets(&self, now: u64) -> Vec<(&'static str, &RunRecord)> {
        let mut out = Vec::new();
        for &(label, min_age, max_age) in WINDOWS {
            let hit = self
                .runs
                .iter()
                .filter(|r| {
                    let age = now.saturating_sub(r.timestamp);
                    age >= min_age && age <= max_age
                })
                .max_by_key(|r| r.timestamp);
            if let Some(run) = hit {
                out.push((label, run));
            }
        }
        out
    }

    /// Mark untouched durability contracts scheduled in this run as consumed
    /// so overlapping runs within the same retention window never re-fetch them.
    /// Returns `true` if any manifest record changed.
    pub fn mark_untouched_consumed(&mut self, consumed: &[(String, ContractInstanceId)]) -> bool {
        if consumed.is_empty() {
            return false;
        }
        let mut changed = false;
        for (run_id, contract_id) in consumed {
            for run in &mut self.runs {
                if run.run_id != *run_id {
                    continue;
                }
                for rec in &mut run.contracts {
                    if rec.id == *contract_id
                        && rec.untouched_window.is_some()
                        && !rec.untouched_consumed
                    {
                        rec.untouched_consumed = true;
                        changed = true;
                    }
                }
            }
        }
        changed
    }

    /// Append this run and prune anything past the keep horizon.
    pub fn record_run(&mut self, run: RunRecord, now: u64) {
        self.runs.push(run);
        self.runs
            .retain(|r| now.saturating_sub(r.timestamp) <= KEEP_SECS);
        self.runs.sort_by_key(|r| r.timestamp);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 1_800_000_000;
    const HOUR: u64 = 3600;

    fn run_at_secs(id: &str, age_secs: u64) -> RunRecord {
        RunRecord {
            run_id: id.to_string(),
            timestamp: NOW - age_secs,
            contracts: Vec::new(),
        }
    }

    fn run_at(id: &str, age_hours: u64) -> RunRecord {
        run_at_secs(id, age_hours * HOUR)
    }

    fn windows(m: &Manifest) -> Vec<(&'static str, String)> {
        m.retention_targets(NOW)
            .into_iter()
            .map(|(w, r)| (w, r.run_id.clone()))
            .collect()
    }

    #[test]
    fn empty_manifest_has_no_targets() {
        assert!(windows(&Manifest::default()).is_empty());
    }

    #[test]
    fn each_window_selects_its_own_run() {
        let m = Manifest {
            runs: vec![
                run_at("d1", 24),
                run_at("d2", 48),
                run_at("d7", 168),
                run_at("d15", 360),
            ],
        };
        assert_eq!(
            windows(&m),
            vec![
                ("24h", "d1".to_string()),
                ("48h", "d2".to_string()),
                ("7d", "d7".to_string()),
                ("15d", "d15".to_string()),
            ]
        );
    }

    #[test]
    fn window_with_no_run_is_skipped_without_shifting_the_others() {
        // Nothing in the 48h window: the 7d window must still resolve, and
        // the 24h run must not be dragged in to fill the gap.
        let m = Manifest {
            runs: vec![run_at("d1", 24), run_at("d7", 168)],
        };
        assert_eq!(
            windows(&m),
            vec![("24h", "d1".to_string()), ("7d", "d7".to_string())]
        );
    }

    #[test]
    fn window_bounds_are_inclusive_and_exclude_just_outside() {
        // Check each window's exact lower and upper bounds in separate manifests
        // so the newer bound cannot mask an off-by-one bug on the older bound.
        for &(label, min_age, max_age) in WINDOWS {
            let at_min = Manifest {
                runs: vec![run_at_secs("lo", min_age)],
            };
            assert_eq!(
                windows(&at_min),
                vec![(label, "lo".to_string())],
                "{label} lower bound {min_age}s must be inclusive"
            );

            let at_max = Manifest {
                runs: vec![run_at_secs("hi", max_age)],
            };
            assert_eq!(
                windows(&at_max),
                vec![(label, "hi".to_string())],
                "{label} upper bound {max_age}s must be inclusive"
            );

            let outside = Manifest {
                runs: vec![
                    run_at_secs("too-new", min_age - 1),
                    run_at_secs("too-old", max_age + 1),
                ],
            };
            assert!(
                windows(&outside).is_empty(),
                "{label} must exclude {min_age}-1s and {max_age}+1s"
            );
        }
    }

    #[test]
    fn newest_run_wins_inside_a_window() {
        let m = Manifest {
            runs: vec![run_at("older", 29), run_at("newer", 21)],
        };
        assert_eq!(windows(&m), vec![("24h", "newer".to_string())]);
    }

    #[test]
    fn record_run_prunes_past_the_keep_horizon_and_keeps_order() {
        let mut m = Manifest {
            runs: vec![
                run_at_secs("past-horizon", KEEP_SECS + 1),
                run_at_secs("exact-horizon", KEEP_SECS),
                run_at("d15", 15 * 24),
            ],
        };
        m.record_run(run_at("today", 0), NOW);
        let ids: Vec<&str> = m.runs.iter().map(|r| r.run_id.as_str()).collect();
        assert_eq!(
            ids,
            vec!["exact-horizon", "d15", "today"],
            "runs older than KEEP_SECS must be pruned while KEEP_SECS exact and 15d runs survive"
        );
    }

    #[test]
    fn a_run_still_needed_by_the_widest_window_survives_pruning() {
        // The keep horizon must outlive the widest window (372h = 15.5d) or the
        // 15d check would silently stop having anything to ask for.
        let (widest_label, _, widest_max_age) = *WINDOWS.last().expect("windows non-empty");
        let mut m = Manifest::default();
        m.record_run(run_at_secs("edge", widest_max_age), NOW);
        m.record_run(run_at("today", 0), NOW);
        assert_eq!(m.runs.len(), 2);
        assert!(KEEP_SECS >= widest_max_age);
        assert_eq!(
            windows(&m),
            vec![(widest_label, "edge".to_string())],
            "run at widest window upper bound must survive pruning AND remain selectable"
        );
    }

    #[test]
    fn manifest_contract_record_untouched_window_defaults_to_none_for_old_manifests() {
        let id = ContractInstanceId::new([0x42; 32]);
        let legacy_json = serde_json::json!({
            "id": id,
            "label": "small-0",
            "size": 128,
            "state_hash": "abc"
        });
        let legacy: ContractRecord =
            serde_json::from_value(legacy_json).expect("legacy manifest record must deserialize");
        assert_eq!(legacy.untouched_window, None);
        assert!(!legacy.untouched_consumed);

        let untouched = ContractRecord {
            id,
            label: "untouched-7d".to_string(),
            size: 128,
            state_hash: "abc".to_string(),
            untouched_window: Some("7d".to_string()),
            untouched_consumed: false,
        };
        let encoded = serde_json::to_string(&untouched).expect("serialize");
        let decoded: ContractRecord = serde_json::from_str(&encoded).expect("deserialize");
        assert_eq!(decoded.untouched_window.as_deref(), Some("7d"));
        assert!(!decoded.untouched_consumed);

        let mut manifest = Manifest {
            runs: vec![RunRecord {
                run_id: "r1".to_string(),
                timestamp: NOW - 7 * 24 * HOUR,
                contracts: vec![decoded],
            }],
        };
        assert!(manifest.mark_untouched_consumed(&[("r1".to_string(), id)]));
        assert!(manifest.runs[0].contracts[0].untouched_consumed);
        assert!(!manifest.mark_untouched_consumed(&[("r1".to_string(), id)]));
    }
}
