use super::*;

fn addr(s: &str) -> SocketAddr {
    s.parse().unwrap()
}

#[test]
fn a_ghost_is_due_only_at_a_second_sweep_after_the_wait() {
    let t0 = Instant::now();
    let a = addr("203.0.113.1:1");
    let clean: BTreeSet<_> = [a].into();
    let mut sweep = GhostSweep::default();
    assert!(sweep.observe(&clean, t0).is_empty(), "first sighting");
    assert!(
        sweep
            .observe(&clean, t0 + GHOST_CONFIRM_AFTER - Duration::from_secs(1))
            .is_empty(),
        "before the wait"
    );
    assert_eq!(sweep.observe(&clean, t0 + GHOST_CONFIRM_AFTER), vec![a]);
}

#[test]
fn a_sweep_where_the_entry_is_not_clean_restarts_its_wait() {
    let t0 = Instant::now();
    let a = addr("203.0.113.1:2");
    let clean: BTreeSet<_> = [a].into();
    let mut sweep = GhostSweep::default();
    sweep.observe(&clean, t0);
    // Blocked (or back to normal) at the second sweep.
    sweep.observe(&BTreeSet::new(), t0 + GHOST_CONFIRM_AFTER);
    assert!(
        sweep
            .observe(&clean, t0 + GHOST_CONFIRM_AFTER * 2)
            .is_empty(),
        "the wait starts again"
    );
    assert_eq!(sweep.observe(&clean, t0 + GHOST_CONFIRM_AFTER * 3), vec![a]);
}

#[test]
fn one_sweep_removes_a_bounded_number() {
    let t0 = Instant::now();
    let clean: BTreeSet<_> = (0..(MAX_GHOST_REMOVALS_PER_SWEEP as u16 + 5))
        .map(|p| SocketAddr::new(IpAddr::V4(Ipv4Addr::new(203, 0, 113, 2)), 1000 + p))
        .collect();
    let mut sweep = GhostSweep::default();
    sweep.observe(&clean, t0);
    assert_eq!(
        sweep.observe(&clean, t0 + GHOST_CONFIRM_AFTER).len(),
        MAX_GHOST_REMOVALS_PER_SWEEP
    );
}

#[test]
fn an_owed_fallback_expires() {
    let t0 = Instant::now();
    let a = addr("203.0.113.1:3");
    let mut sweep = GhostSweep::default();
    sweep.owe_fallback(a, t0);
    assert!(sweep.fallback_owed(a, t0 + FALLBACK_OWED_FOR - Duration::from_millis(1)));
    assert!(!sweep.fallback_owed(a, t0 + FALLBACK_OWED_FOR));
    sweep.observe(&BTreeSet::new(), t0 + FALLBACK_OWED_FOR);
    assert!(
        sweep.fallback_owed_until.is_empty(),
        "expired entries dropped"
    );
}
