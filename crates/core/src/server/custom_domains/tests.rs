use super::*;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::body::Body;
use axum::extract::ConnectInfo;
use tower::ServiceExt;

const TARGET: &str = "try.example.org";
const TARGET_IP: &str = "203.0.113.10";
const OTHER_IP: &str = "198.51.100.7";

fn id(seed: u8) -> ContractInstanceId {
    ContractInstanceId::new([seed; 32])
}

fn txt(s: &str) -> Vec<u8> {
    s.as_bytes().to_vec()
}

// ---------------------------------------------------------------------------
// Mock DNS
// ---------------------------------------------------------------------------

type TxtResult = Result<DnsAnswer<Vec<Vec<u8>>>, DnsError>;
type IpResult = Result<DnsAnswer<Vec<IpAddr>>, DnsError>;

/// DNS whose answers tests can change at any time, which counts every query
/// per name, and which can hold queries open until released.
#[derive(Default)]
struct MockDns {
    txt: parking_lot::Mutex<HashMap<String, TxtResult>>,
    ip: parking_lot::Mutex<HashMap<String, IpResult>>,
    txt_calls: parking_lot::Mutex<HashMap<String, usize>>,
    ip_calls: parking_lot::Mutex<HashMap<String, usize>>,
    /// When set, every query waits for this to be notified (or closed).
    gate: parking_lot::Mutex<Option<Arc<tokio::sync::Semaphore>>>,
    /// Wildcard TXT answers: `_freenet.<one label>.<parent>` with no explicit
    /// answer gets the one set here for `<parent>`.
    wildcard_txt: parking_lot::Mutex<HashMap<String, TxtResult>>,
    /// TXT queries that matched a wildcard (the probes).
    wildcard_calls: parking_lot::Mutex<usize>,
}

impl MockDns {
    fn set_txt(&self, name: &str, r: TxtResult) {
        self.txt.lock().insert(name.to_string(), r);
    }
    fn set_ip(&self, name: &str, r: IpResult) {
        self.ip.lock().insert(name.to_string(), r);
    }
    fn set_wildcard_txt(&self, parent: &str, r: TxtResult) {
        self.wildcard_txt.lock().insert(parent.to_string(), r);
    }
    fn wildcard_calls(&self) -> usize {
        *self.wildcard_calls.lock()
    }
    fn txt_calls(&self, name: &str) -> usize {
        self.txt_calls.lock().get(name).copied().unwrap_or(0)
    }
    fn ip_calls(&self, name: &str) -> usize {
        self.ip_calls.lock().get(name).copied().unwrap_or(0)
    }
    /// Hold every query until the returned semaphore gets permits.
    fn hold(&self) -> Arc<tokio::sync::Semaphore> {
        let s = Arc::new(tokio::sync::Semaphore::new(0));
        *self.gate.lock() = Some(s.clone());
        s
    }
    /// A standard verified setup for `host` -> contract `id(seed)`.
    fn map(&self, host: &str, seed: u8, ttl: Duration) {
        self.set_txt(
            &format!("_freenet.{host}"),
            Ok(DnsAnswer {
                data: vec![txt(&format!("contract={}", id(seed)))],
                ttl,
            }),
        );
        self.set_ip(
            host,
            Ok(DnsAnswer {
                data: vec![TARGET_IP.parse().unwrap()],
                ttl,
            }),
        );
    }
}

/// `Arc<MockDns>` as the resolver, so the test keeps a handle.
struct SharedMock(Arc<MockDns>);

impl DnsResolver for SharedMock {
    fn lookup_txt(&self, name: String) -> BoxFuture<'static, TxtResult> {
        let m = self.0.clone();
        async move {
            *m.txt_calls.lock().entry(name.clone()).or_default() += 1;
            let gate = m.gate.lock().clone();
            if let Some(g) = gate {
                let _p = g.acquire().await;
            }
            if let Some(r) = m.txt.lock().get(&name).cloned() {
                return r;
            }
            let parent = name
                .strip_prefix("_freenet.")
                .and_then(|rest| rest.split_once('.'))
                .map(|(_, parent)| parent.to_string());
            match parent.and_then(|p| m.wildcard_txt.lock().get(&p).cloned()) {
                Some(r) => {
                    *m.wildcard_calls.lock() += 1;
                    r
                }
                None => Err(DnsError::NotFound),
            }
        }
        .boxed()
    }
    fn lookup_ip(&self, name: String) -> BoxFuture<'static, IpResult> {
        let m = self.0.clone();
        async move {
            *m.ip_calls.lock().entry(name.clone()).or_default() += 1;
            let gate = m.gate.lock().clone();
            if let Some(g) = gate {
                let _p = g.acquire().await;
            }
            m.ip.lock()
                .get(&name)
                .cloned()
                .unwrap_or(Err(DnsError::NotFound))
        }
        .boxed()
    }
}

fn mock() -> Arc<MockDns> {
    let m = Arc::new(MockDns::default());
    m.set_ip(
        TARGET,
        Ok(DnsAnswer {
            data: vec![TARGET_IP.parse().unwrap()],
            ttl: Duration::from_secs(300),
        }),
    );
    m
}

fn static_hosts() -> Arc<HashSet<String>> {
    Arc::new(crate::server::build_allowed_hosts(
        std::net::Ipv4Addr::LOCALHOST.into(),
        7530,
        &[TARGET.to_string()],
    ))
}

fn domains_with(m: &Arc<MockDns>, max: usize, timeout: Duration) -> Arc<CustomDomains> {
    Arc::new(
        CustomDomains::with_limits(
            &[TARGET.to_string()],
            static_hosts(),
            Arc::new(SharedMock(m.clone())),
            max,
            timeout,
        )
        .unwrap(),
    )
}

fn domains_with_file(m: &Arc<MockDns>, file: &std::path::Path) -> Arc<CustomDomains> {
    Arc::new(
        CustomDomains::new(
            &[TARGET.to_string()],
            static_hosts(),
            Arc::new(SharedMock(m.clone())),
        )
        .unwrap()
        .with_approved_names_file(file.to_path_buf()),
    )
}

fn domains(m: &Arc<MockDns>) -> Arc<CustomDomains> {
    domains_with(m, MAX_CONCURRENT_LOOKUPS, LOOKUP_TIMEOUT)
}

// ---------------------------------------------------------------------------
// Hostname validation
// ---------------------------------------------------------------------------

#[test]
fn hostname_normalization_accepts_and_canonicalises() {
    for (raw, want) in [
        ("example.com", "example.com"),
        ("WWW.Example.COM", "www.example.com"),
        ("example.com.", "example.com"),
        ("example.com:443", "example.com"),
        ("example.com:80", "example.com"),
        ("a-b.c0.example", "a-b.c0.example"),
        ("xn--bcher-kva.example", "xn--bcher-kva.example"),
    ] {
        assert_eq!(normalize_hostname(raw).as_deref(), Ok(want), "{raw}");
    }
}

#[test]
fn hostname_normalization_rejects_before_any_lookup() {
    let long_label = "a".repeat(64);
    let too_long = format!("{}.com", ["abcdefghi"; 26].join("."));
    assert!(too_long.len() > 253);
    for raw in [
        "",
        "com",
        "localhost",
        "foo.localhost",
        "1.2.3.4",
        "1.2.3.4:443",
        "[::1]",
        "::1",
        "example.com:8080",
        "example..com",
        ".example.com",
        "-a.example.com",
        "a-.example.com",
        "exa_mple.com",
        "exa mple.com",
        "ex%61mple.com",
        "example.com/path",
        &format!("{long_label}.com"),
        &too_long,
    ] {
        assert!(normalize_hostname(raw).is_err(), "{raw:?} must be refused");
    }
}

// ---------------------------------------------------------------------------
// TXT parsing
// ---------------------------------------------------------------------------

#[test]
fn txt_single_valid_mapping() {
    let r = parse_txt_records(&[txt(&format!("contract={}", id(1)))]);
    assert_eq!(r, Ok(id(1)));
}

#[test]
fn txt_key_is_case_insensitive_and_other_tokens_are_ignored() {
    let r = parse_txt_records(&[
        txt("v=spf1 include:_spf.example.net ~all"),
        txt(&format!("foo=bar CONTRACT={} future=1 lonely-token", id(2))),
        txt("google-site-verification=abc"),
    ]);
    assert_eq!(r, Ok(id(2)));
}

#[test]
fn txt_same_id_in_several_records_is_not_ambiguous() {
    let r = parse_txt_records(&[
        txt(&format!("contract={}", id(3))),
        txt(&format!("contract={}\tcontract={}", id(3), id(3))),
    ]);
    assert_eq!(r, Ok(id(3)));
}

#[test]
fn txt_two_distinct_ids_are_ambiguous() {
    let r = parse_txt_records(&[
        txt(&format!("contract={}", id(4))),
        txt(&format!("contract={}", id(5))),
    ]);
    assert!(matches!(r, Err(TxtError::Ambiguous(ids)) if ids.len() == 2));
    // Also within one record.
    let r = parse_txt_records(&[txt(&format!("contract={} contract={}", id(4), id(5)))]);
    assert!(matches!(r, Err(TxtError::Ambiguous(_))));
}

#[test]
fn txt_without_contract_is_no_contract() {
    assert_eq!(parse_txt_records(&[]), Err(TxtError::NoContract));
    assert_eq!(
        parse_txt_records(&[txt("hello world"), txt("contractx=1"), vec![0xff, 0xfe]]),
        Err(TxtError::NoContract)
    );
}

#[test]
fn txt_bad_ids_are_invalid() {
    let full = id(6).to_string();
    let short = bs58::encode([7u8; 31]).into_string();
    let long = bs58::encode([7u8; 33]).into_string();
    for bad in [
        "contract=".to_string(),
        "contract=0OIl".to_string(), // not in the base58 alphabet
        format!("contract={short}"),
        format!("contract={long}"),
        format!("contract={}", &full[..full.len() - 1]),
        // Leading '1' is a zero byte: 33 bytes, not a spelling of `full`.
        format!("contract=1{full}"),
    ] {
        assert!(
            matches!(
                parse_txt_records(&[txt(&bad)]),
                Err(TxtError::InvalidContract(_))
            ),
            "{bad}"
        );
    }
    // Junk bytes in the value.
    assert!(matches!(
        parse_txt_records(&[b"contract=\xff\xfe".to_vec()]),
        Err(TxtError::InvalidContract(_))
    ));
    // The longest valid id is the bound.
    assert_eq!(
        bs58::encode([0xffu8; 32]).into_string().len(),
        MAX_CONTRACT_ID_CHARS
    );
    // A huge all-base58 value is rejected, and by its length: the check sits
    // before the (quadratic) decode.
    let huge = format!("contract={}", "z".repeat(64 * 1024));
    assert!(matches!(
        parse_txt_records(&[txt(&huge)]),
        Err(TxtError::InvalidContract(_))
    ));
    let src = include_str!("../custom_domains.rs");
    let body = &src[src.find("fn parse_contract_id(").unwrap()..];
    let check = body
        .find("    if value.len() > MAX_CONTRACT_ID_CHARS {\n        return None;\n    }")
        .expect("the length guard, unconditional, returning None");
    assert!(check < body.find("bs58::decode(value)").unwrap());
}

// ---------------------------------------------------------------------------
// Resolution, caching, coalescing
// ---------------------------------------------------------------------------

#[tokio::test]
async fn verified_mapping_resolves_and_is_verified_sync() {
    let m = mock();
    m.map("www.example.com", 1, Duration::from_secs(300));
    let d = domains(&m);
    assert!(!d.is_verified("www.example.com"), "nothing cached yet");
    assert_eq!(d.resolve("www.example.com").await, Verdict::Verified(id(1)));
    for host in [
        "www.example.com",
        "WWW.EXAMPLE.COM",
        "www.example.com:443",
        "www.example.com.",
    ] {
        assert!(d.is_verified(host), "{host}");
    }
    assert!(!d.is_verified("other.example.com"));
    assert!(!d.is_verified("www.example.com:8443"));
    // Static hosts and targets are never "verified custom domains".
    assert!(!d.is_verified(TARGET));
}

#[tokio::test]
async fn missing_txt_is_rejected() {
    let m = mock();
    m.set_ip(
        "nope.example.com",
        Ok(DnsAnswer {
            data: vec![TARGET_IP.parse().unwrap()],
            ttl: Duration::from_secs(300),
        }),
    );
    let d = domains(&m);
    assert!(matches!(
        d.resolve("nope.example.com").await,
        Verdict::Rejected(_)
    ));
    assert!(!d.is_verified("nope.example.com"));
}

#[tokio::test]
async fn not_pointing_at_us_is_rejected() {
    let m = mock();
    m.map("elsewhere.example.com", 1, Duration::from_secs(300));
    m.set_ip(
        "elsewhere.example.com",
        Ok(DnsAnswer {
            data: vec![OTHER_IP.parse().unwrap()],
            ttl: Duration::from_secs(300),
        }),
    );
    let d = domains(&m);
    match d.resolve("elsewhere.example.com").await {
        Verdict::Rejected(why) => assert!(why.contains("does not point at"), "{why}"),
        v @ (Verdict::Verified(_) | Verdict::Transient(_)) => {
            panic!("expected rejection, got {v:?}")
        }
    }
    assert!(!d.is_verified("elsewhere.example.com"));
}

#[tokio::test]
async fn any_shared_address_counts_as_pointing_at_us() {
    let m = mock();
    m.map("multi.example.com", 1, Duration::from_secs(300));
    m.set_ip(
        "multi.example.com",
        Ok(DnsAnswer {
            data: vec![OTHER_IP.parse().unwrap(), TARGET_IP.parse().unwrap()],
            ttl: Duration::from_secs(300),
        }),
    );
    assert_eq!(
        domains(&m).resolve("multi.example.com").await,
        Verdict::Verified(id(1))
    );
}

#[tokio::test]
async fn invalid_txt_is_rejected_even_when_pointing_at_us() {
    let m = mock();
    m.map("bad.example.com", 1, Duration::from_secs(300));
    m.set_txt(
        "_freenet.bad.example.com",
        Ok(DnsAnswer {
            data: vec![txt(&format!("contract={} contract={}", id(1), id(2)))],
            ttl: Duration::from_secs(300),
        }),
    );
    assert!(matches!(
        domains(&m).resolve("bad.example.com").await,
        Verdict::Rejected(_)
    ));
}

#[tokio::test]
async fn dns_failure_is_transient_not_verified() {
    let m = mock();
    m.map("flaky.example.com", 1, Duration::from_secs(300));
    m.set_txt(
        "_freenet.flaky.example.com",
        Err(DnsError::Transient("SERVFAIL".into())),
    );
    let d = domains(&m);
    assert!(matches!(
        d.resolve("flaky.example.com").await,
        Verdict::Transient(_)
    ));
    assert!(!d.is_verified("flaky.example.com"));
}

#[tokio::test]
async fn unresolvable_target_is_transient_never_definite() {
    let m = mock();
    m.map("site.example.com", 1, Duration::from_secs(300));
    m.set_ip(TARGET, Err(DnsError::NotFound));
    let d = domains(&m);
    assert!(matches!(
        d.resolve("site.example.com").await,
        Verdict::Transient(_)
    ));
}

#[tokio::test(start_paused = true)]
async fn verified_mapping_expires_with_ttl_and_a_change_takes_effect() {
    let m = mock();
    m.map("ttl.example.com", 1, Duration::from_secs(120));
    let d = domains(&m);
    assert_eq!(d.resolve("ttl.example.com").await, Verdict::Verified(id(1)));
    assert_eq!(m.txt_calls("_freenet.ttl.example.com"), 1);

    // Owner repoints the TXT record to another contract.
    m.map("ttl.example.com", 2, Duration::from_secs(120));
    tokio::time::advance(Duration::from_secs(119)).await;
    assert_eq!(
        d.resolve("ttl.example.com").await,
        Verdict::Verified(id(1)),
        "still cached inside the TTL"
    );
    assert_eq!(m.txt_calls("_freenet.ttl.example.com"), 1);

    tokio::time::advance(Duration::from_secs(2) + TRUST_SKEW).await;
    assert!(
        !d.is_verified("ttl.example.com"),
        "expired entry is not trusted"
    );
    assert_eq!(d.resolve("ttl.example.com").await, Verdict::Verified(id(2)));
    assert_eq!(m.txt_calls("_freenet.ttl.example.com"), 2);
}

#[tokio::test(start_paused = true)]
async fn removing_the_mapping_withdraws_verification_after_expiry() {
    let m = mock();
    m.map("gone.example.com", 1, Duration::from_secs(60));
    let d = domains(&m);
    assert_eq!(
        d.resolve("gone.example.com").await,
        Verdict::Verified(id(1))
    );
    m.set_txt("_freenet.gone.example.com", Err(DnsError::NotFound));
    tokio::time::advance(Duration::from_secs(61)).await;
    assert!(matches!(
        d.resolve("gone.example.com").await,
        Verdict::Rejected(_)
    ));
    assert!(!d.is_verified("gone.example.com"));
}

#[tokio::test(start_paused = true)]
async fn ttl_is_clamped_to_bounds() {
    let m = mock();
    m.map("short.example.com", 1, Duration::from_secs(1));
    m.map("long.example.com", 2, Duration::from_secs(86_400));
    // Make the target's TTL not the binding term for this test.
    m.set_ip(
        TARGET,
        Ok(DnsAnswer {
            data: vec![TARGET_IP.parse().unwrap()],
            ttl: Duration::from_secs(86_400),
        }),
    );
    let d = domains(&m);
    d.resolve("short.example.com").await;
    d.resolve("long.example.com").await;
    tokio::time::advance(MIN_POSITIVE_TTL - Duration::from_secs(1)).await;
    d.resolve("short.example.com").await;
    assert_eq!(
        m.txt_calls("_freenet.short.example.com"),
        1,
        "a 1 s TTL is held for at least MIN_POSITIVE_TTL"
    );
    tokio::time::advance(MAX_POSITIVE_TTL).await;
    d.resolve("long.example.com").await;
    assert_eq!(
        m.txt_calls("_freenet.long.example.com"),
        2,
        "a 1 day TTL is re-checked after MAX_POSITIVE_TTL"
    );
}

#[tokio::test(start_paused = true)]
async fn negative_answers_are_cached_with_definite_and_transient_ttls() {
    let m = mock();
    let d = domains(&m);
    // Definite: no TXT, no addresses.
    assert!(matches!(
        d.resolve("no.example.com").await,
        Verdict::Rejected(_)
    ));
    // Transient.
    m.map("blip.example.com", 1, Duration::from_secs(300));
    m.set_txt(
        "_freenet.blip.example.com",
        Err(DnsError::Transient("timeout".into())),
    );
    assert!(matches!(
        d.resolve("blip.example.com").await,
        Verdict::Transient(_)
    ));

    tokio::time::advance(TRANSIENT_NEGATIVE_TTL - Duration::from_secs(1)).await;
    d.resolve("no.example.com").await;
    d.resolve("blip.example.com").await;
    assert_eq!(m.txt_calls("_freenet.no.example.com"), 1);
    assert_eq!(
        m.txt_calls("_freenet.blip.example.com"),
        1,
        "transient cached"
    );

    // The DNS recovers; the transient entry expires after 15 s.
    m.map("blip.example.com", 1, Duration::from_secs(300));
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(
        d.resolve("blip.example.com").await,
        Verdict::Verified(id(1))
    );
    assert_eq!(m.txt_calls("_freenet.blip.example.com"), 2);
    d.resolve("no.example.com").await;
    assert_eq!(
        m.txt_calls("_freenet.no.example.com"),
        1,
        "definite answer still cached at 16 s"
    );

    tokio::time::advance(DEFINITE_NEGATIVE_TTL).await;
    d.resolve("no.example.com").await;
    assert_eq!(m.txt_calls("_freenet.no.example.com"), 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_lookups_for_one_host_coalesce_into_one_query() {
    let m = mock();
    m.map("busy.example.com", 1, Duration::from_secs(300));
    // Warm the target cache so only the domain's own queries are counted.
    let d = domains_with(&m, MAX_CONCURRENT_LOOKUPS, Duration::from_secs(60));
    d.target_addresses().await.unwrap();
    let gate = m.hold();

    let mut tasks = Vec::new();
    for _ in 0..64 {
        let d = d.clone();
        tasks.push(tokio::spawn(
            async move { d.resolve("busy.example.com").await },
        ));
    }
    // Release the query only once every task holds the shared future: one
    // clone per task plus the in-flight map's own.
    while m.txt_calls("_freenet.busy.example.com") == 0
        || d.serve
            .inflight
            .get("busy.example.com")
            .and_then(|f| f.strong_count())
            .unwrap_or(0)
            < 65
    {
        tokio::task::yield_now().await;
    }
    assert_eq!(
        m.txt_calls("_freenet.busy.example.com"),
        1,
        "still one query"
    );
    gate.add_permits(1000);
    for t in tasks {
        assert_eq!(t.await.unwrap(), Verdict::Verified(id(1)));
    }
    assert_eq!(m.txt_calls("_freenet.busy.example.com"), 1);
    assert_eq!(m.ip_calls("busy.example.com"), 1);
    assert!(
        d.serve.inflight.is_empty(),
        "the in-flight entry is removed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn exhausted_lookup_capacity_fails_fast_and_is_not_cached() {
    let m = mock();
    m.map("a.example.com", 1, Duration::from_secs(300));
    m.map("b.example.com", 2, Duration::from_secs(300));
    let d = domains_with(&m, 1, Duration::from_secs(60));
    d.target_addresses().await.unwrap();
    let gate = m.hold();

    let held = {
        let d = d.clone();
        tokio::spawn(async move { d.resolve("a.example.com").await })
    };
    while m.txt_calls("_freenet.a.example.com") == 0 {
        tokio::task::yield_now().await;
    }
    // Fail fast, no queueing: this returns while `a` is still held.
    let v = d.resolve("b.example.com").await;
    assert!(matches!(v, Verdict::Transient(_)), "{v:?}");
    assert_eq!(
        m.txt_calls("_freenet.b.example.com"),
        0,
        "no query was made"
    );

    gate.add_permits(1000);
    assert_eq!(held.await.unwrap(), Verdict::Verified(id(1)));
    // "Busy" says nothing about b.example.com, so it was not cached.
    assert_eq!(d.resolve("b.example.com").await, Verdict::Verified(id(2)));
}

#[tokio::test(start_paused = true)]
async fn a_hung_lookup_times_out_as_transient_and_releases_its_permit() {
    let m = mock();
    m.map("slow.example.com", 1, Duration::from_secs(300));
    m.map("next.example.com", 2, Duration::from_secs(300));
    let d = domains_with(&m, 1, LOOKUP_TIMEOUT);
    let gate = m.hold();
    assert!(matches!(
        d.resolve("slow.example.com").await,
        Verdict::Transient(_)
    ));
    gate.add_permits(1000);
    // The single permit is free again.
    assert_eq!(
        d.resolve("next.example.com").await,
        Verdict::Verified(id(2))
    );
}

#[tokio::test(start_paused = true)]
async fn diagnose_does_a_fresh_lookup_and_leaves_the_serving_cache_alone() {
    let m = mock();
    let d = domains(&m);
    assert!(matches!(
        d.resolve("fix.example.com").await,
        Verdict::Rejected(_)
    ));
    // Customer fixes DNS; the negative cache would hold the old answer 60 s.
    m.map("fix.example.com", 3, Duration::from_secs(300));
    let diag = d.diagnose("Fix.Example.com.").await;
    assert!(diag.verified, "{diag:?}");
    assert!(diag.hostname_valid);
    assert_eq!(diag.hostname.as_deref(), Some("fix.example.com"));
    assert_eq!(diag.txt_name.as_deref(), Some("_freenet.fix.example.com"));
    assert!(diag.txt_found);
    assert_eq!(diag.contract, Some(id(3).to_string()));
    assert_eq!(
        diag.host_addresses,
        vec![TARGET_IP.parse::<IpAddr>().unwrap()]
    );
    assert_eq!(
        diag.target_addresses,
        vec![TARGET_IP.parse::<IpAddr>().unwrap()]
    );
    assert!(diag.points_at_us);
    assert_eq!(diag.cache_ttl_secs, 300);
    // A check never changes what serving uses: the old answer stands until
    // its own TTL ends.
    assert!(!d.is_verified("fix.example.com"));
    assert!(d.positive.get("fix.example.com").is_none());
    assert!(matches!(
        d.resolve("fix.example.com").await,
        Verdict::Rejected(_)
    ));
    tokio::time::advance(DEFINITE_NEGATIVE_TTL + Duration::from_secs(1)).await;
    assert_eq!(d.resolve("fix.example.com").await, Verdict::Verified(id(3)));
}

#[tokio::test]
async fn diagnose_reports_each_failure() {
    let m = mock();
    let d = domains(&m);
    let bad = d.diagnose("not a host").await;
    assert!(!bad.hostname_valid && bad.hostname_error.is_some());
    assert_eq!(m.txt_calls("_freenet.not a host"), 0);

    let own = d.diagnose(TARGET).await;
    assert!(own.hostname_error.is_some() && !own.verified);

    m.set_ip(
        "away.example.com",
        Ok(DnsAnswer {
            data: vec![OTHER_IP.parse().unwrap()],
            ttl: Duration::from_secs(300),
        }),
    );
    m.set_txt(
        "_freenet.away.example.com",
        Ok(DnsAnswer {
            data: vec![txt("contract=nope")],
            ttl: Duration::from_secs(300),
        }),
    );
    let away = d.diagnose("away.example.com").await;
    assert!(!away.verified && !away.transient);
    assert!(away.txt_found);
    assert!(away.txt_error.is_some(), "{away:?}");
    assert_eq!(away.txt_records, vec!["contract=nope".to_string()]);
    assert!(!away.points_at_us);
    assert_eq!(away.cache_ttl_secs, DEFINITE_NEGATIVE_TTL.as_secs());
    // Serializes for the JSON check endpoint.
    serde_json::to_string(&away).unwrap();
}

#[test]
fn invalid_targets_are_refused_at_construction() {
    let m = mock();
    for bad in [
        vec![],
        vec!["localhost".to_string()],
        vec!["1.2.3.4".to_string()],
    ] {
        assert!(
            CustomDomains::new(&bad, static_hosts(), Arc::new(SharedMock(m.clone()))).is_err(),
            "{bad:?}"
        );
    }
    let d = CustomDomains::new(
        &["Web.Example.org".into(), "try.example.org".into()],
        static_hosts(),
        Arc::new(SharedMock(m)),
    )
    .unwrap();
    assert_eq!(&**d.public_origin(), "https://web.example.org");
}

// ---------------------------------------------------------------------------
// Middleware, driven through the wrapped router
// ---------------------------------------------------------------------------

/// An inner router that records what reached it: the URI it saw and whether
/// the custom-domain extension was attached. Also serves a few redirects.
fn echo_router(hits: Arc<AtomicUsize>) -> axum::Router {
    async fn echo(req: Request) -> Response {
        let ext = req
            .extensions()
            .get::<CustomDomainRequest>()
            .map(|c| format!("{}|{}", c.host, c.contract))
            .unwrap_or_else(|| "-".into());
        format!("{} ext={ext}", req.uri()).into_response()
    }
    axum::Router::new()
        .route(
            "/v1/contract/web/{key}/redirect-here",
            axum::routing::get(
                |axum::extract::Path(key): axum::extract::Path<String>| async move {
                    axum::response::Redirect::to(&format!("/v1/contract/web/{key}/landed?a=1"))
                },
            ),
        )
        .route(
            "/v1/contract/web/{key}/redirect-root",
            axum::routing::get(
                |axum::extract::Path(key): axum::extract::Path<String>| async move {
                    axum::response::Redirect::permanent(&format!("/v2/contract/web/{key}"))
                },
            ),
        )
        .route(
            "/v1/contract/web/{key}/redirect-other",
            axum::routing::get(|| async {
                axum::response::Redirect::to("/v1/contract/web/SOMEOTHERKEY/x")
            }),
        )
        .fallback(echo)
        .layer(axum::middleware::from_fn(
            move |req: Request, next: Next| {
                let hits = hits.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    next.run(req).await
                }
            },
        ))
}

struct Harness {
    router: axum::Router,
    hits: Arc<AtomicUsize>,
    dns: Arc<MockDns>,
}

fn harness() -> Harness {
    let dns = mock();
    dns.map("app.example.com", 1, Duration::from_secs(300));
    let hits = Arc::new(AtomicUsize::new(0));
    let router = wrap_router(echo_router(hits.clone()), domains(&dns));
    Harness { router, hits, dns }
}

async fn send(
    router: &axum::Router,
    req: axum::http::Request<Body>,
) -> (StatusCode, HeaderMap, String) {
    let resp = router.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = axum::body::to_bytes(resp.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, headers, String::from_utf8_lossy(&body).into_owned())
}

fn get(host: &str, uri: &str) -> axum::http::Request<Body> {
    axum::http::Request::builder()
        .uri(uri)
        .header(header::HOST, host)
        .body(Body::empty())
        .unwrap()
}

#[tokio::test]
async fn custom_host_paths_are_rewritten_into_the_mapped_contract() {
    let h = harness();
    let c = id(1).to_string();
    for (path, want) in [
        ("/", format!("/v1/contract/web/{c}/")),
        ("/about", format!("/v1/contract/web/{c}/about")),
        (
            "/docs/deep/page.html",
            format!("/v1/contract/web/{c}/docs/deep/page.html"),
        ),
        (
            "/assets/app.js",
            format!("/v1/contract/web/{c}/assets/app.js"),
        ),
        (
            "/a%20b/c%2Fd?x=1&y=%26z&invite=abc",
            format!("/v1/contract/web/{c}/a%20b/c%2Fd?x=1&y=%26z&invite=abc"),
        ),
        ("/?q", format!("/v1/contract/web/{c}/?q")),
        // Node routes become contract paths: unreachable on a custom host.
        (
            "/peer/127.0.0.1:1",
            format!("/v1/contract/web/{c}/peer/127.0.0.1:1"),
        ),
        ("/routing", format!("/v1/contract/web/{c}/routing")),
        (
            "/contract/xyz",
            format!("/v1/contract/web/{c}/contract/xyz"),
        ),
        (
            "/hosted/import",
            format!("/v1/contract/web/{c}/hosted/import"),
        ),
        ("/v1", format!("/v1/contract/web/{c}/v1")),
        (
            "/v1/hosted/domains",
            format!("/v1/contract/web/{c}/v1/hosted/domains"),
        ),
        (
            "/v1/app-grants",
            format!("/v1/contract/web/{c}/v1/app-grants"),
        ),
        ("/permission", format!("/v1/contract/web/{c}/permission")),
        (
            "/V1/contract/web/x/",
            format!("/v1/contract/web/{c}/V1/contract/web/x/"),
        ),
    ] {
        let (status, _, body) = send(&h.router, get("app.example.com", path)).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert_eq!(body, format!("{want} ext=app.example.com|{c}"), "{path}");
    }
}

#[tokio::test]
async fn reserved_paths_and_the_mapped_prefix_pass_through() {
    let h = harness();
    let c = id(1).to_string();
    for path in [
        "/v1/contract/command".to_string(),
        "/v2/contract/command?encodingProtocol=native".to_string(),
        "/permission/pending".to_string(),
        "/permission/events/ws".to_string(),
        "/v1/version".to_string(),
        "/v2/version".to_string(),
        "/v1/hosted/export".to_string(),
        "/v1/hosted/migrate/mint".to_string(),
        "/v2/hosted/migrate/pull?pt=abc".to_string(),
        "/freenet-notify-sw.js".to_string(),
        format!("/v1/contract/web/{c}/"),
        format!("/v1/contract/web/{c}/x/y.js?__sandbox=1"),
        format!("/v2/contract/web/{c}/x"),
        format!("/v1/contract/web/{c}"),
    ] {
        let (status, _, body) = send(&h.router, get("app.example.com", &path)).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert_eq!(body, format!("{path} ext=app.example.com|{c}"), "{path}");
    }
}

#[tokio::test]
async fn another_contract_is_404_on_a_custom_host_and_never_routed() {
    let h = harness();
    let c = id(1).to_string();
    let other = id(2).to_string();
    for path in [
        format!("/v1/contract/web/{other}/"),
        format!("/v2/contract/web/{other}/page"),
        format!("/v1/contract/web/{other}"),
        // A longer segment that merely starts with the mapped id.
        format!("/v1/contract/web/{c}x/"),
        // A percent-encoded spelling is not the mapped id string.
        format!("/v1/contract/web/%{:02X}{}/", c.as_bytes()[0], &c[1..]),
        "/v1/contract/web/".to_string(),
        "/v1/contract/web".to_string(),
        "/v1/contract/web//".to_string(),
    ] {
        let before = h.hits.load(Ordering::SeqCst);
        let (status, _, _) = send(&h.router, get("app.example.com", &path)).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
        assert_eq!(
            h.hits.load(Ordering::SeqCst),
            before,
            "{path} reached the router"
        );
    }
}

#[tokio::test]
async fn unknown_invalid_and_misdirected_hosts_get_the_404_page_and_no_routing() {
    let h = harness();
    h.dns.set_ip(
        "stranger.example.com",
        Ok(DnsAnswer {
            data: vec![OTHER_IP.parse().unwrap()],
            ttl: Duration::from_secs(300),
        }),
    );
    h.dns
        .map("pointless.example.com", 1, Duration::from_secs(300));
    h.dns.set_ip(
        "pointless.example.com",
        Ok(DnsAnswer {
            data: vec![OTHER_IP.parse().unwrap()],
            ttl: Duration::from_secs(300),
        }),
    );
    for host in [
        "unknown.example.com",
        "stranger.example.com",
        "pointless.example.com",
        "foo.localhost",
        "app.example.com:8443",
        "single-label",
    ] {
        let (status, headers, body) = send(&h.router, get(host, "/")).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{host}");
        assert!(body.contains("not set up for Freenet"), "{host}: {body}");
        assert_eq!(headers.get(header::CACHE_CONTROL).unwrap(), "no-store");
        assert!(!body.contains(host), "the page does not reflect the Host");
    }
    assert_eq!(h.hits.load(Ordering::SeqCst), 0);
    // Invalid names never reach DNS.
    assert_eq!(h.dns.txt_calls("_freenet.foo.localhost"), 0);
    assert_eq!(h.dns.txt_calls("_freenet.single-label"), 0);
}

#[tokio::test]
async fn dns_failure_on_a_custom_host_is_503_and_not_routed() {
    let h = harness();
    h.dns.map("down.example.com", 1, Duration::from_secs(300));
    h.dns.set_ip(
        "down.example.com",
        Err(DnsError::Transient("SERVFAIL".into())),
    );
    let (status, headers, _) = send(&h.router, get("down.example.com", "/")).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert!(headers.get(header::RETRY_AFTER).is_some());
    assert_eq!(h.hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn static_ip_and_localhost_hosts_are_untouched() {
    let h = harness();
    let other = id(2).to_string();
    for host in [
        TARGET,
        "TRY.EXAMPLE.ORG",
        "127.0.0.1:7530",
        "[::1]:7530",
        "localhost:7530",
        "localhost",
        "10.0.0.5:7530",
    ] {
        for path in [
            "/".to_string(),
            "/peer/x".to_string(),
            format!("/v1/contract/web/{other}/page?x=1"),
        ] {
            let (status, _, body) = send(&h.router, get(host, &path)).await;
            assert_eq!(status, StatusCode::OK, "{host}{path}");
            assert_eq!(body, format!("{path} ext=-"), "{host}{path}");
        }
    }
    // No Host header at all: passes through for the existing checks to refuse.
    let req = axum::http::Request::builder()
        .uri("/")
        .body(Body::empty())
        .unwrap();
    let (_, _, body) = send(&h.router, req).await;
    assert_eq!(body, "/ ext=-");
    assert_eq!(h.dns.txt_calls(&format!("_freenet.{TARGET}")), 0);
}

#[tokio::test]
async fn location_into_the_mapped_prefix_is_rewritten_to_the_clean_path() {
    let h = harness();
    let (status, headers, _) = send(&h.router, get("app.example.com", "/redirect-here")).await;
    assert!(status.is_redirection());
    assert_eq!(headers.get(header::LOCATION).unwrap(), "/landed?a=1");

    let (_, headers, _) = send(&h.router, get("app.example.com", "/redirect-root")).await;
    assert_eq!(headers.get(header::LOCATION).unwrap(), "/");

    // A Location for anything else is left alone.
    let (_, headers, _) = send(&h.router, get("app.example.com", "/redirect-other")).await;
    assert_eq!(
        headers.get(header::LOCATION).unwrap(),
        "/v1/contract/web/SOMEOTHERKEY/x"
    );

    // And on the public host nothing is rewritten.
    let c = id(1).to_string();
    let (_, headers, _) = send(
        &h.router,
        get(TARGET, &format!("/v1/contract/web/{c}/redirect-here")),
    )
    .await;
    assert_eq!(
        headers.get(header::LOCATION).unwrap().to_str().unwrap(),
        format!("/v1/contract/web/{c}/landed?a=1")
    );
}

#[test]
fn clean_location_cases() {
    let c = "KEY";
    assert_eq!(
        clean_location("/v1/contract/web/KEY/", c).as_deref(),
        Some("/")
    );
    assert_eq!(
        clean_location("/v1/contract/web/KEY", c).as_deref(),
        Some("/")
    );
    assert_eq!(
        clean_location("/v2/contract/web/KEY/a/b?x=1", c).as_deref(),
        Some("/a/b?x=1")
    );
    assert_eq!(
        clean_location("/v1/contract/web/KEY?x=1", c).as_deref(),
        Some("/?x=1")
    );
    assert_eq!(clean_location("/v1/contract/web/KEYS/", c), None);
    assert_eq!(clean_location("https://x/v1/contract/web/KEY/", c), None);
    assert_eq!(clean_location("/elsewhere", c), None);
}

// ---------------------------------------------------------------------------
// The `ask` endpoint
// ---------------------------------------------------------------------------

fn ask(host: &str, domain: &str, peer: Option<&str>) -> axum::http::Request<Body> {
    let mut req = axum::http::Request::builder()
        .uri(format!("{AUTHORIZE_PATH}?domain={domain}"))
        .header(header::HOST, host)
        .body(Body::empty())
        .unwrap();
    if let Some(peer) = peer {
        req.extensions_mut()
            .insert(ConnectInfo::<SocketAddr>(peer.parse().unwrap()));
    }
    req
}

#[tokio::test]
async fn ask_endpoint_answers_the_local_proxy_only() {
    let h = harness();
    let loopback = Some("127.0.0.1:50000");
    // Verified -> 200, anything else -> 403.
    for host in [
        "127.0.0.1:7530",
        "localhost:7530",
        "[::1]:7530",
        "localhost",
    ] {
        let (status, _, _) = send(&h.router, ask(host, "app.example.com", loopback)).await;
        assert_eq!(status, StatusCode::OK, "{host}");
    }
    let (status, _, _) = send(
        &h.router,
        ask("127.0.0.1:7530", "APP.example.com.", Some("[::1]:5")),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "normalized, IPv6 loopback peer");
    for domain in [
        "unknown.example.com",
        "localhost",
        "1.2.3.4",
        TARGET,
        "bad%20host",
        "",
    ] {
        let (status, _, _) = send(&h.router, ask("127.0.0.1:7530", domain, loopback)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "{domain:?}");
    }
    let (status, _, _) = send(
        &h.router,
        ask(
            "127.0.0.1:7530",
            "app.example.com",
            Some("[::ffff:127.0.0.1]:9"),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "v4-mapped loopback peer");

    // Refused: not loopback, a non-local Host, or any forwarding header.
    let (status, _, _) = send(
        &h.router,
        ask("127.0.0.1:7530", "app.example.com", Some("192.168.1.2:5")),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "LAN peer");
    let (status, _, _) = send(&h.router, ask("127.0.0.1:7530", "app.example.com", None)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "no peer address");
    let (status, _, _) = send(&h.router, ask(TARGET, "app.example.com", loopback)).await;
    assert_eq!(status, StatusCode::FORBIDDEN, "public Host via the proxy");
    for hdr in [
        "x-forwarded-for",
        "X-Forwarded-Proto",
        "x-forwarded-host",
        "forwarded",
        "x-real-ip",
    ] {
        let mut req = ask("127.0.0.1:7530", "app.example.com", loopback);
        req.headers_mut().insert(
            axum::http::HeaderName::from_bytes(hdr.as_bytes()).unwrap(),
            HeaderValue::from_static("1"),
        );
        let (status, _, _) = send(&h.router, req).await;
        // A proxied request naming a local Host is refused outright (421)
        // before the ask check is reached.
        assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{hdr}");
    }
    assert_eq!(
        h.hits.load(Ordering::SeqCst),
        0,
        "never reaches the inner router"
    );

    // On a custom host the path is contract space like any other.
    let (status, _, body) = send(
        &h.router,
        ask("app.example.com", "app.example.com", loopback),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body.starts_with(&format!("/v1/contract/web/{}{AUTHORIZE_PATH}", id(1))),
        "{body}"
    );
}

#[tokio::test]
async fn ask_endpoint_does_a_bounded_lookup_for_an_unseen_domain() {
    let h = harness();
    h.dns.map("fresh.example.com", 4, Duration::from_secs(300));
    let (status, _, _) = send(
        &h.router,
        ask("127.0.0.1:7530", "fresh.example.com", Some("127.0.0.1:1")),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(h.dns.txt_calls("_freenet.fresh.example.com"), 1);
    // A repeated handshake for the name is answered from the ask cache.
    let (status, _, _) = send(
        &h.router,
        ask("127.0.0.1:7530", "fresh.example.com", Some("127.0.0.1:1")),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(h.dns.txt_calls("_freenet.fresh.example.com"), 1);
    // It does not fill the serving cache: the first real request looks the
    // name up itself.
    send(&h.router, get("fresh.example.com", "/")).await;
    assert_eq!(h.dns.txt_calls("_freenet.fresh.example.com"), 2);
}

// ---------------------------------------------------------------------------
// Host trust
// ---------------------------------------------------------------------------

#[tokio::test]
async fn host_trust_accepts_a_custom_domain_only_while_verified() {
    let m = mock();
    m.map("app.example.com", 1, Duration::from_secs(300));
    let d = domains(&m);
    let allowed =
        crate::server::AllowedHosts::new((*static_hosts()).clone()).with_custom_domains(d.clone());
    let headers = |host: &str| {
        let mut h = HeaderMap::new();
        h.insert(header::HOST, host.parse().unwrap());
        h
    };
    let is_allowed = crate::client_events::websocket::is_allowed_host;
    assert!(
        !is_allowed(&headers("app.example.com"), &allowed),
        "not yet resolved"
    );
    d.resolve("app.example.com").await;
    assert!(is_allowed(&headers("app.example.com"), &allowed));
    assert!(is_allowed(&headers("App.Example.Com:443"), &allowed));
    assert!(!is_allowed(&headers("evil.example.com"), &allowed));
    assert!(
        is_allowed(&headers(TARGET), &allowed),
        "static host unchanged"
    );

    // The Origin check the WebSocket upgrade and permission endpoints share.
    let trusted = |host: &str, origin: &str| {
        crate::server::client_api::is_origin_trusted(&headers(host), origin, Some(&allowed), None)
    };
    assert!(trusted("app.example.com", "https://app.example.com"));
    assert!(!trusted("app.example.com", "https://evil.example.com"));
    assert!(!trusted("evil.example.com", "https://evil.example.com"));
    assert!(!trusted("app.example.com", "null"));

    // Without the resolver attached, the same host is refused.
    let plain = crate::server::AllowedHosts::new((*static_hosts()).clone());
    assert!(!is_allowed(&headers("app.example.com"), &plain));
}

#[test]
fn bridge_options_are_json_and_cannot_close_the_script() {
    let req = CustomDomainRequest {
        host: "app.example.com".into(),
        contract: id(1),
        public_origin: Arc::from("https://try.example.org</script><b>"),
    };
    let opts = crate::server::path_handlers::custom_domain_bridge_options_for_test(&req);
    assert!(!opts.contains('<'), "{opts}");
    let v: serde_json::Value = serde_json::from_str(&opts).unwrap();
    assert_eq!(v["cleanUrls"], true);
    assert_eq!(v["publicOrigin"], "https://try.example.org</script><b>");
}

// ---------------------------------------------------------------------------
// Verification page and check endpoint
// ---------------------------------------------------------------------------

async fn check_json(
    router: &axum::Router,
    host: &str,
    domain: &str,
) -> (StatusCode, HeaderMap, serde_json::Value) {
    let uri = format!(
        "/v1/hosted/domains/check?domain={}",
        url_encode_component(domain)
    );
    let (status, headers, body) = send(router, get(host, &uri)).await;
    (status, headers, serde_json::from_str(&body).expect(&body))
}

fn url_encode_component(s: &str) -> String {
    s.bytes()
        .map(|b| match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                (b as char).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect()
}

#[tokio::test]
async fn domains_page_is_served_on_the_nodes_own_hosts_only() {
    let h = harness();
    for host in [
        TARGET,
        "TRY.example.org",
        "localhost:7530",
        "127.0.0.1:7530",
    ] {
        for path in ["/v1/hosted/domains", "/v2/hosted/domains"] {
            let (status, headers, body) = send(&h.router, get(host, path)).await;
            assert_eq!(status, StatusCode::OK, "{host}{path}");
            assert!(
                body.contains("<h1>Use your own domain</h1>"),
                "{host}{path}"
            );
            assert!(body.contains("data-target=\"try.example.org\""));
            assert!(body.contains(page::DOCS_URL));
            assert!(body.contains("function describeChecks("), "script inlined");
            assert!(!body.contains("{script}") && !body.contains("{style}"));
            let csp = headers
                .get(header::CONTENT_SECURITY_POLICY)
                .unwrap()
                .to_str()
                .unwrap();
            assert!(csp.contains("default-src 'none'"), "{csp}");
            assert!(csp.contains("frame-ancestors 'none'"), "{csp}");
            assert_eq!(headers.get(header::X_FRAME_OPTIONS).unwrap(), "DENY");
            assert_eq!(headers.get(header::CACHE_CONTROL).unwrap(), "no-store");
        }
    }
    assert_eq!(h.hits.load(Ordering::SeqCst), 0, "answered before routing");

    // A custom host: these paths are contract space, as before.
    let c = id(1).to_string();
    for path in [
        "/v1/hosted/domains",
        "/v1/hosted/domains/check?domain=x.example.com",
    ] {
        let (status, _, body) = send(&h.router, get("app.example.com", path)).await;
        assert_eq!(status, StatusCode::OK, "{path}");
        assert!(
            body.starts_with(&format!("/v1/contract/web/{c}{path}")),
            "{path}: {body}"
        );
    }
    // An unmapped host gets the not-set-up page, not the verification page.
    let (status, _, body) = send(&h.router, get("unknown.example.com", "/v1/hosted/domains")).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert!(!body.contains("Use your own domain"));
    // An IP that is not one of the node's hosts passes through to the router
    // (which has no such route) instead of getting the page.
    let before = h.hits.load(Ordering::SeqCst);
    let (_, _, body) = send(&h.router, get("10.0.0.5:7530", "/v1/hosted/domains")).await;
    assert_eq!(body, "/v1/hosted/domains ext=-");
    assert_eq!(h.hits.load(Ordering::SeqCst), before + 1);
    // No Host header: not served.
    let req = axum::http::Request::builder()
        .uri("/v1/hosted/domains")
        .body(Body::empty())
        .unwrap();
    let (_, _, body) = send(&h.router, req).await;
    assert_eq!(body, "/v1/hosted/domains ext=-");
}

#[tokio::test]
async fn domains_endpoints_are_get_only() {
    let h = harness();
    for path in [
        "/v1/hosted/domains",
        "/v1/hosted/domains/check?domain=app.example.com",
    ] {
        for method in ["POST", "PUT", "DELETE"] {
            let req = axum::http::Request::builder()
                .method(method)
                .uri(path)
                .header(header::HOST, TARGET)
                .body(Body::empty())
                .unwrap();
            let (status, headers, _) = send(&h.router, req).await;
            assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED, "{method} {path}");
            assert_eq!(headers.get(header::ALLOW).unwrap(), "GET, HEAD");
        }
    }
    assert_eq!(h.dns.txt_calls("_freenet.app.example.com"), 0);
}

#[tokio::test]
async fn check_endpoint_reports_a_verified_domain() {
    let h = harness();
    let (status, headers, v) = check_json(&h.router, TARGET, "App.Example.com").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers.get(header::CACHE_CONTROL).unwrap(), "no-store");
    assert!(
        headers
            .get(header::CONTENT_TYPE)
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("application/json")
    );
    assert_eq!(v["verified"], true);
    assert_eq!(v["hostname"], "app.example.com");
    assert_eq!(v["txt_status"], "ok");
    assert_eq!(v["points_status"], "ok");
    assert_eq!(v["contract"], id(1).to_string());
    assert_eq!(v["target_hosts"][0], TARGET);
    // A fresh lookup each time (the page's purpose is to see a DNS fix).
    check_json(&h.router, TARGET, "app.example.com").await;
    assert_eq!(h.dns.txt_calls("_freenet.app.example.com"), 2);
}

#[tokio::test]
async fn check_endpoint_reports_each_failure_kind() {
    let h = harness();
    let addr = |ip: &str| {
        Ok(DnsAnswer {
            data: vec![ip.parse().unwrap()],
            ttl: Duration::from_secs(300),
        })
    };
    let records = |rs: &[String]| {
        Ok(DnsAnswer {
            data: rs.iter().map(|r| txt(r)).collect(),
            ttl: Duration::from_secs(300),
        })
    };
    // No TXT, pointing at us.
    h.dns.set_ip("notxt.example.com", addr(TARGET_IP));
    // TXT without contract=.
    h.dns.set_ip("nocontract.example.com", addr(TARGET_IP));
    h.dns.set_txt(
        "_freenet.nocontract.example.com",
        records(&["v=spf1 -all".into()]),
    );
    // Bad id.
    h.dns.set_ip("badid.example.com", addr(TARGET_IP));
    h.dns.set_txt(
        "_freenet.badid.example.com",
        records(&["contract=nope".into()]),
    );
    // Two ids.
    h.dns.set_ip("two.example.com", addr(TARGET_IP));
    h.dns.set_txt(
        "_freenet.two.example.com",
        records(&[format!("contract={}", id(1)), format!("contract={}", id(2))]),
    );
    // Valid TXT, pointing elsewhere.
    h.dns.map("away.example.com", 1, Duration::from_secs(300));
    h.dns.set_ip("away.example.com", addr(OTHER_IP));
    // Valid TXT, no addresses at all.
    h.dns.set_txt(
        "_freenet.noaddr.example.com",
        records(&[format!("contract={}", id(1))]),
    );
    // SERVFAIL on the TXT.
    h.dns.map("flaky.example.com", 1, Duration::from_secs(300));
    h.dns.set_txt(
        "_freenet.flaky.example.com",
        Err(DnsError::Transient("SERVFAIL".into())),
    );

    for (domain, txt_status, points_status, transient) in [
        ("notxt.example.com", "missing", "ok", false),
        ("nocontract.example.com", "no_contract", "ok", false),
        ("badid.example.com", "invalid", "ok", false),
        ("two.example.com", "ambiguous", "ok", false),
        ("away.example.com", "ok", "elsewhere", false),
        ("noaddr.example.com", "ok", "no_addresses", false),
        ("flaky.example.com", "lookup_failed", "ok", true),
    ] {
        let (status, _, v) = check_json(&h.router, TARGET, domain).await;
        assert_eq!(status, StatusCode::OK, "{domain}");
        assert_eq!(v["verified"], false, "{domain}");
        assert_eq!(v["txt_status"], txt_status, "{domain}: {v}");
        assert_eq!(v["points_status"], points_status, "{domain}: {v}");
        assert_eq!(v["transient"], transient, "{domain}");
    }
    let (_, _, v) = check_json(&h.router, TARGET, "two.example.com").await;
    assert_eq!(v["ambiguous_contracts"].as_array().unwrap().len(), 2);
    // The test addresses are documentation ranges, which are not public
    // unicast: the check reports that they exist, never what they are.
    let (_, _, v) = check_json(&h.router, TARGET, "away.example.com").await;
    assert_eq!(v["host_addresses"], serde_json::json!([]), "{v}");
    assert_eq!(v["host_addresses_withheld"], 1);
    assert_eq!(v["target_addresses"], serde_json::json!([]));
    assert_eq!(v["target_addresses_withheld"], 1);
    assert!(!v.to_string().contains(OTHER_IP) && !v.to_string().contains(TARGET_IP));

    // Our own target failing to resolve is not the domain's fault. (A fresh
    // harness: the one above has the target's addresses cached.)
    let h = harness();
    h.dns.map("fine.example.com", 1, Duration::from_secs(300));
    h.dns
        .set_ip(TARGET, Err(DnsError::Transient("timeout".into())));
    let (_, _, v) = check_json(&h.router, TARGET, "fine.example.com").await;
    assert_eq!(v["points_status"], "target_unavailable", "{v}");
    assert_eq!(v["transient"], true);
}

#[tokio::test]
async fn check_endpoint_refuses_invalid_input_without_a_lookup() {
    let h = harness();
    let long = "a".repeat(5000);
    for domain in [
        "bad host",
        "localhost",
        "1.2.3.4",
        "-x.example.com",
        "x",
        &long,
    ] {
        let (status, headers, v) = check_json(&h.router, TARGET, domain).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{domain}");
        assert_eq!(headers.get(header::CACHE_CONTROL).unwrap(), "no-store");
        assert_eq!(v["hostname_valid"], false);
        assert!(v["hostname_error"].is_string());
        assert!(
            v["domain"].as_str().unwrap().len() <= 256,
            "echo is bounded"
        );
    }
    // The service's own hostname is not a custom domain.
    let (status, _, v) = check_json(&h.router, TARGET, TARGET).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(v["verified"], false);
    assert!(v["hostname_error"].is_string());
    // Missing or empty parameter.
    for uri in [
        "/v1/hosted/domains/check",
        "/v1/hosted/domains/check?domain=",
        "/v1/hosted/domains/check?domain=%20",
    ] {
        let (status, _, body) = send(&h.router, get(TARGET, uri)).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        assert!(body.contains("\"error\""), "{body}");
    }
    assert!(
        h.dns.txt_calls.lock().is_empty(),
        "no TXT query for invalid input: {:?}",
        h.dns.txt_calls.lock()
    );
}

/// Yields until `done` holds, panicking with `what` after 10 s.
async fn spin_until(what: &str, mut done: impl FnMut() -> bool) {
    // Bounded by steps as well as time: with tokio's clock paused, time does
    // not advance while this keeps yielding.
    let start = tokio::time::Instant::now();
    let mut steps = 0u32;
    while !done() {
        steps += 1;
        assert!(
            start.elapsed() < Duration::from_secs(10) && steps < 1_000_000,
            "timed out waiting until {what}"
        );
        tokio::task::yield_now().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn check_endpoint_has_its_own_small_pool_and_cannot_starve_serving() {
    let dns = mock();
    for i in 0..6u8 {
        dns.map(
            &format!("c{i}-example.com"),
            i + 1,
            Duration::from_secs(300),
        );
    }
    dns.map("app.example.com", 9, Duration::from_secs(300));
    let d = domains_with(&dns, 1, Duration::from_secs(60));
    d.target_addresses().await.unwrap();
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), d.clone());
    let gate = dns.hold();
    // Fill the check pool.
    let mut held = Vec::new();
    for i in 0..MAX_CONCURRENT_DIAGNOSES {
        let router = router.clone();
        let name = format!("c{i}-example.com");
        held.push(tokio::spawn(async move {
            check_json(&router, TARGET, &name).await
        }));
    }
    // Bounded, so a check that never takes a check permit fails here
    // instead of hanging the test.
    spin_until("the checks hold every check permit", || {
        d.check.permits.available_permits() == 0
    })
    .await;
    // One more check fails fast, without a query.
    let extra = format!("c{}-example.com", MAX_CONCURRENT_DIAGNOSES);
    let (status, _, v) = check_json(&router, TARGET, &extra).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["transient"], true, "{v}");
    assert_eq!(v["txt_status"], "not_checked");
    assert_eq!(dns.txt_calls(&format!("_freenet.{extra}")), 0, "no query");
    // Serving still has its own permit.
    assert_eq!(
        d.serve.permits.available_permits(),
        1,
        "checks took no serving permit"
    );
    let serving = {
        let d = d.clone();
        tokio::spawn(async move { d.resolve("app.example.com").await })
    };
    spin_until("serving queries while the checks are held", || {
        dns.txt_calls("_freenet.app.example.com") > 0
    })
    .await;
    gate.add_permits(1000);
    assert_eq!(serving.await.unwrap(), Verdict::Verified(id(9)));
    for h in held {
        assert_eq!(h.await.unwrap().2["verified"], true);
    }
}

#[test]
fn page_html_escaping() {
    assert_eq!(
        page::escape_html_for_test("<a href=\"x\">'&'</a>"),
        "&lt;a href=&quot;x&quot;&gt;&#39;&amp;&#39;&lt;/a&gt;"
    );
}

// ---------------------------------------------------------------------------
// Review batch: host spoofing, starvation, issuance, cache bound
// ---------------------------------------------------------------------------

fn with_header(mut req: axum::http::Request<Body>, k: &str, v: &str) -> axum::http::Request<Body> {
    req.headers_mut().append(
        axum::http::HeaderName::from_bytes(k.as_bytes()).unwrap(),
        HeaderValue::from_str(v).unwrap(),
    );
    req
}

#[tokio::test]
async fn proxied_request_naming_a_local_host_is_misdirected() {
    let h = harness();
    for host in [
        "127.0.0.1",
        "127.0.0.1:7530",
        "[::1]:7530",
        "localhost",
        "localhost:7530",
    ] {
        for hdr in [
            "x-forwarded-for",
            "x-forwarded-host",
            "forwarded",
            "x-real-ip",
        ] {
            let req = with_header(get(host, "/"), hdr, "203.0.113.99");
            let (status, _, _) = send(&h.router, req).await;
            assert_eq!(status, StatusCode::MISDIRECTED_REQUEST, "{host} {hdr}");
        }
    }
    // The verification page is not reachable that way either.
    let req = with_header(
        get("127.0.0.1:7530", "/v1/hosted/domains"),
        "x-forwarded-for",
        "1",
    );
    assert_eq!(
        send(&h.router, req).await.0,
        StatusCode::MISDIRECTED_REQUEST
    );
    assert_eq!(h.hits.load(Ordering::SeqCst), 0, "never reaches the router");
    // A local Host with no forwarding header is today's local access.
    let (status, _, _) = send(&h.router, get("127.0.0.1:7530", "/")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(h.hits.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn the_custom_site_header_never_reaches_the_nodes_own_hosts() {
    let h = harness();
    for host in [TARGET, "127.0.0.1:7530", "localhost", "[::1]"] {
        for uri in [
            "/",
            "/v1/hosted/domains",
            "/v1/hosted/domains/check?domain=a.b.com",
        ] {
            let req = with_header(get(host, uri), CUSTOM_SITE_HEADER, "1");
            let (status, _, body) = send(&h.router, req).await;
            assert_eq!(status, StatusCode::NOT_FOUND, "{host}{uri}");
            assert!(body.contains("not set up for Freenet"), "{host}{uri}");
        }
    }
    // No Host at all, from the custom site, is refused too.
    let req = axum::http::Request::builder()
        .uri("/")
        .header(CUSTOM_SITE_HEADER, "1")
        .body(Body::empty())
        .unwrap();
    assert_eq!(send(&h.router, req).await.0, StatusCode::NOT_FOUND);
    assert_eq!(h.hits.load(Ordering::SeqCst), 0);
    // A verified custom domain is served normally with it.
    let req = with_header(get("app.example.com", "/about"), CUSTOM_SITE_HEADER, "1");
    let (status, _, body) = send(&h.router, req).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body.starts_with(&format!("/v1/contract/web/{}/about", id(1))),
        "{body}"
    );
}

#[tokio::test]
async fn ambiguous_or_malformed_host_headers_are_refused() {
    let h = harness();
    // Prime the mapping so a refusal is not just "unknown domain".
    assert_eq!(
        send(&h.router, get("app.example.com", "/")).await.0,
        StatusCode::OK
    );
    let hits = h.hits.load(Ordering::SeqCst);

    let two = with_header(get("app.example.com", "/"), "host", TARGET);
    assert_eq!(
        send(&h.router, two).await.0,
        StatusCode::NOT_FOUND,
        "two Host headers"
    );
    let two_same = with_header(get("app.example.com", "/"), "host", "app.example.com");
    assert_eq!(
        send(&h.router, two_same).await.0,
        StatusCode::NOT_FOUND,
        "duplicated Host"
    );
    let absolute = get(
        "app.example.com",
        &format!("http://{TARGET}/v1/hosted/domains"),
    );
    assert_eq!(
        send(&h.router, absolute).await.0,
        StatusCode::NOT_FOUND,
        "absolute-form"
    );
    let absolute_custom = get(TARGET, "http://app.example.com/");
    assert_eq!(
        send(&h.router, absolute_custom).await.0,
        StatusCode::NOT_FOUND,
        "absolute-form naming a custom host under the target's Host"
    );
    let userinfo = get("user@app.example.com", "/");
    assert_eq!(
        send(&h.router, userinfo).await.0,
        StatusCode::NOT_FOUND,
        "userinfo"
    );
    let mut non_utf8 = get("x.example.com", "/");
    non_utf8.headers_mut().insert(
        header::HOST,
        HeaderValue::from_bytes(b"app.\xffexample.com").unwrap(),
    );
    assert_eq!(
        send(&h.router, non_utf8).await.0,
        StatusCode::NOT_FOUND,
        "non-UTF-8"
    );
    assert_eq!(h.hits.load(Ordering::SeqCst), hits, "none was routed");

    // Same authority in absolute form, and a trailing dot with a port, are
    // the same host.
    let same = get("app.example.com", "http://app.example.com/x");
    assert_eq!(send(&h.router, same).await.0, StatusCode::OK);
    let dotted = get("app.example.com.:443", "/x");
    let (status, _, body) = send(&h.router, dotted).await;
    assert_eq!(status, StatusCode::OK);
    assert!(
        body.contains(&format!("ext=app.example.com|{}", id(1))),
        "{body}"
    );
}

#[tokio::test(start_paused = true)]
async fn an_expired_mapping_is_served_stale_while_refreshes_fail_transiently() {
    let m = mock();
    m.map("app.example.com", 1, Duration::from_secs(300));
    let d = domains(&m);
    assert_eq!(d.resolve("app.example.com").await, Verdict::Verified(id(1)));
    tokio::time::advance(Duration::from_secs(301) + TRUST_SKEW).await;
    assert!(
        !d.is_verified("app.example.com"),
        "expired, not yet refreshed"
    );

    m.set_txt(
        "_freenet.app.example.com",
        Err(DnsError::Transient("SERVFAIL".into())),
    );
    assert_eq!(d.resolve("app.example.com").await, Verdict::Verified(id(1)));
    assert!(
        d.is_verified("app.example.com"),
        "trusted while served stale"
    );
    assert_eq!(m.txt_calls("_freenet.app.example.com"), 2);
    // Retried at the transient TTL, not on every request.
    assert_eq!(d.resolve("app.example.com").await, Verdict::Verified(id(1)));
    assert_eq!(m.txt_calls("_freenet.app.example.com"), 2);
    tokio::time::advance(TRANSIENT_NEGATIVE_TTL + Duration::from_secs(1)).await;
    assert_eq!(d.resolve("app.example.com").await, Verdict::Verified(id(1)));
    assert_eq!(
        m.txt_calls("_freenet.app.example.com"),
        3,
        "refresh retried"
    );

    // A recovered resolver refreshes it for a full TTL again.
    m.map("app.example.com", 1, Duration::from_secs(300));
    tokio::time::advance(TRANSIENT_NEGATIVE_TTL + Duration::from_secs(1)).await;
    assert_eq!(d.resolve("app.example.com").await, Verdict::Verified(id(1)));
    // Fresh again (for the target set's remaining TTL, which also bounds it).
    tokio::time::advance(Duration::from_secs(200)).await;
    assert!(d.is_verified("app.example.com"));

    // Past the grace period the stale mapping is gone.
    m.set_txt(
        "_freenet.app.example.com",
        Err(DnsError::Transient("SERVFAIL".into())),
    );
    tokio::time::advance(Duration::from_secs(2)).await;
    assert_eq!(d.resolve("app.example.com").await, Verdict::Verified(id(1)));
    // Well past expiry plus the grace period (the entry expires within its
    // 300 s TTL).
    tokio::time::advance(STALE_GRACE + Duration::from_secs(300)).await;
    assert!(!d.is_verified("app.example.com"), "grace over");
    assert!(matches!(
        d.resolve("app.example.com").await,
        Verdict::Transient(_)
    ));
    assert!(!d.is_verified("app.example.com"));
}

#[tokio::test(start_paused = true)]
async fn a_definite_failure_ends_a_stale_mapping_at_once() {
    let m = mock();
    m.map("app.example.com", 1, Duration::from_secs(300));
    let d = domains(&m);
    d.resolve("app.example.com").await;
    tokio::time::advance(Duration::from_secs(301)).await;
    m.set_txt(
        "_freenet.app.example.com",
        Err(DnsError::Transient("timeout".into())),
    );
    assert_eq!(d.resolve("app.example.com").await, Verdict::Verified(id(1)));
    assert!(d.is_verified("app.example.com"));
    // The TXT record is removed: the next refresh says no.
    m.set_txt("_freenet.app.example.com", Err(DnsError::NotFound));
    tokio::time::advance(TRANSIENT_NEGATIVE_TTL + Duration::from_secs(1)).await;
    assert!(matches!(
        d.resolve("app.example.com").await,
        Verdict::Rejected(_)
    ));
    assert!(!d.is_verified("app.example.com"), "withdrawn at once");
}

#[tokio::test(start_paused = true)]
async fn an_expired_mapping_is_served_stale_when_no_lookup_permit_is_free() {
    let m = mock();
    m.map("app.example.com", 1, Duration::from_secs(300));
    m.map("hog.example.com", 2, Duration::from_secs(300));
    let d = domains_with(&m, 1, Duration::from_secs(60));
    d.resolve("app.example.com").await;
    tokio::time::advance(Duration::from_secs(301)).await;
    let gate = m.hold();
    let hog = {
        let d = d.clone();
        tokio::spawn(async move { d.resolve("hog.example.com").await })
    };
    spin_until("the hog holds the only permit", || {
        d.serve.permits.available_permits() == 0
    })
    .await;
    // Busy: no refresh possible, the old mapping is served.
    assert_eq!(d.resolve("app.example.com").await, Verdict::Verified(id(1)));
    assert!(d.is_verified("app.example.com"));
    gate.add_permits(1000);
    hog.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn each_dns_query_is_bounded_by_the_query_timeout() {
    let m = mock();
    m.map("slow.example.com", 1, Duration::from_secs(300));
    let d = domains_with(&m, 1, Duration::from_secs(600));
    d.target_addresses().await.unwrap();
    let _gate = m.hold();
    let started = Instant::now();
    let report = d.lookup_with_timeout("slow.example.com").await;
    let took = started.elapsed();
    assert!(
        matches!(report.verdict, Verdict::Transient(_)),
        "{report:?}"
    );
    assert!(
        report.diagnosis.txt_error.as_deref() == Some("DNS query timed out"),
        "{:?}",
        report.diagnosis
    );
    assert!(
        took >= QUERY_TIMEOUT && took < QUERY_TIMEOUT + Duration::from_secs(1),
        "took {took:?}"
    );
    assert_eq!(d.serve.permits.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn a_failing_target_makes_no_overlap_transient_and_is_retried_soon() {
    let m = mock();
    m.set_ip(
        "t2.example.org",
        Err(DnsError::Transient("SERVFAIL".into())),
    );
    // app points at the second target, whose address is not yet known.
    m.map("app.example.com", 1, Duration::from_secs(300));
    m.set_ip(
        "app.example.com",
        Ok(DnsAnswer {
            data: vec![OTHER_IP.parse().unwrap()],
            ttl: Duration::from_secs(300),
        }),
    );
    let d = Arc::new(
        CustomDomains::new(
            &[TARGET.to_string(), "t2.example.org".to_string()],
            static_hosts(),
            Arc::new(SharedMock(m.clone())),
        )
        .unwrap(),
    );
    let v = d.resolve("app.example.com").await;
    assert!(
        matches!(v, Verdict::Transient(_)),
        "not a definite no: {v:?}"
    );
    // The partial target set is cached only briefly.
    let (_, ttl, err) = d.target_addresses().await.unwrap();
    assert!(ttl <= TRANSIENT_NEGATIVE_TTL, "{ttl:?}");
    assert!(err.is_some());

    m.set_ip(
        "t2.example.org",
        Ok(DnsAnswer {
            data: vec![OTHER_IP.parse().unwrap()],
            ttl: Duration::from_secs(300),
        }),
    );
    tokio::time::advance(TRANSIENT_NEGATIVE_TTL + Duration::from_secs(1)).await;
    assert_eq!(d.resolve("app.example.com").await, Verdict::Verified(id(1)));

    // With every target resolving, no overlap is a definite no.
    m.set_ip(
        "app.example.com",
        Ok(DnsAnswer {
            data: vec!["192.0.2.55".parse().unwrap()],
            ttl: Duration::from_secs(300),
        }),
    );
    tokio::time::advance(Duration::from_secs(301)).await;
    assert!(matches!(
        d.resolve("app.example.com").await,
        Verdict::Rejected(_)
    ));
}

// ---------------------------------------------------------------------------
// Certificate budget
// ---------------------------------------------------------------------------

async fn ask_status(router: &axum::Router, name: &str) -> StatusCode {
    send(router, ask("127.0.0.1:7530", name, Some("127.0.0.1:40000")))
        .await
        .0
}

/// `n` mapped names, each under its own registered domain, none served by a
/// wildcard.
fn map_explicit(m: &MockDns, prefix: &str, n: usize) -> Vec<String> {
    (0..n)
        .map(|i| {
            let name = format!("www.{prefix}{i}-example.org");
            m.map(&name, 3, Duration::from_secs(300));
            name
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn ask_approves_a_bounded_number_of_new_names_an_hour_and_always_renews() {
    let m = mock();
    let d = domains(&m);
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), d.clone());
    let names = map_explicit(&m, "p", NEW_CERTS_PER_WINDOW + 1);
    for name in &names[..NEW_CERTS_PER_WINDOW] {
        assert_eq!(ask_status(&router, name).await, StatusCode::OK, "{name}");
    }
    let over = &names[NEW_CERTS_PER_WINDOW];
    let total_txt = || m.txt_calls.lock().values().sum::<usize>();
    let before = total_txt();
    assert_eq!(
        ask_status(&router, over).await,
        StatusCode::FORBIDDEN,
        "the hourly limit on new names"
    );
    assert_eq!(
        total_txt(),
        before + 1,
        "only the name's own TXT query: a refused name costs no probe"
    );
    // A name approved before is always approved again (a renewal).
    assert_eq!(ask_status(&router, &names[0]).await, StatusCode::OK);
    // The window ends.
    tokio::time::advance(NEW_CERT_WINDOW + Duration::from_secs(1)).await;
    m.map(over, 3, Duration::from_secs(300));
    assert_eq!(ask_status(&router, over).await, StatusCode::OK);
}

#[tokio::test(start_paused = true)]
async fn ask_approves_few_names_served_by_wildcard_dns() {
    let m = mock();
    let d = domains(&m);
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), d.clone());
    // `*.wild.example.com` answers every name: TXT and addresses.
    m.set_wildcard_txt(
        "wild.example.com",
        Ok(DnsAnswer {
            data: vec![txt(&format!("contract={}", id(1)))],
            ttl: Duration::from_secs(300),
        }),
    );
    let wild: Vec<String> = (0..=NEW_WILDCARD_CERTS_PER_WINDOW)
        .map(|i| {
            let name = format!("n{i}.wild.example.com");
            m.map(&name, 1, Duration::from_secs(300));
            name
        })
        .collect();
    for name in &wild[..NEW_WILDCARD_CERTS_PER_WINDOW] {
        assert_eq!(ask_status(&router, name).await, StatusCode::OK, "{name}");
    }
    assert_eq!(
        m.wildcard_calls(),
        1,
        "one probe per parent while its answer is cached"
    );
    assert_eq!(
        ask_status(&router, &wild[NEW_WILDCARD_CERTS_PER_WINDOW]).await,
        StatusCode::FORBIDDEN,
        "the limit on wildcard-backed names"
    );
    // Names with explicit records still have room.
    let explicit = map_explicit(&m, "e", 1);
    assert_eq!(ask_status(&router, &explicit[0]).await, StatusCode::OK);
    // A two-label name is never probed (nothing to probe under a TLD).
    m.map("example.net", 2, Duration::from_secs(300));
    let probes = m.wildcard_calls();
    assert_eq!(ask_status(&router, "example.net").await, StatusCode::OK);
    assert_eq!(m.wildcard_calls(), probes);
}

#[tokio::test(start_paused = true)]
async fn a_failed_wildcard_probe_refuses_without_recording_the_name() {
    let m = mock();
    let d = domains(&m);
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), d.clone());
    m.map("www.flaky.example.com", 1, Duration::from_secs(300));
    m.set_wildcard_txt(
        "flaky.example.com",
        Err(DnsError::Transient("timeout".into())),
    );
    assert_eq!(
        ask_status(&router, "www.flaky.example.com").await,
        StatusCode::FORBIDDEN
    );
    assert!(!d.cert_budget.is_approved("www.flaky.example.com"));
    assert!(d.cert_budget.window.lock().new.is_empty());
    // Once the probe answers, the name is approved.
    m.wildcard_txt.lock().remove("flaky.example.com");
    assert_eq!(
        ask_status(&router, "www.flaky.example.com").await,
        StatusCode::OK
    );
}

#[tokio::test(start_paused = true)]
async fn approved_names_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(APPROVED_NAMES_FILE);
    let m = mock();
    let build = || {
        Arc::new(
            CustomDomains::new(
                &[TARGET.to_string()],
                static_hosts(),
                Arc::new(SharedMock(m.clone())),
            )
            .unwrap()
            .with_approved_names_file(file.clone()),
        )
    };
    m.map("www.kept.example.com", 1, Duration::from_secs(300));
    let first = build();
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), first);
    assert_eq!(
        ask_status(&router, "www.kept.example.com").await,
        StatusCode::OK
    );
    assert_eq!(
        std::fs::read_to_string(&file).unwrap(),
        "www.kept.example.com\n"
    );

    // A new instance (a restart) with its whole window used up still renews
    // the name approved before.
    let second = build();
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), second);
    for name in map_explicit(&m, "fill", NEW_CERTS_PER_WINDOW) {
        assert_eq!(ask_status(&router, &name).await, StatusCode::OK);
    }
    let fresh = map_explicit(&m, "fresh", 1);
    assert_eq!(ask_status(&router, &fresh[0]).await, StatusCode::FORBIDDEN);
    assert_eq!(
        ask_status(&router, "www.kept.example.com").await,
        StatusCode::OK,
        "renewed after the restart"
    );
}

#[test]
fn a_missing_or_corrupt_approved_names_file_is_tolerated() {
    let dir = tempfile::tempdir().unwrap();
    let missing = CertBudget::new(Some(dir.path().join("absent.txt")));
    assert!(missing.approved.lock().names.is_empty());

    let file = dir.path().join(APPROVED_NAMES_FILE);
    let mut bytes = b"www.good.example.com\n\xff\xfe garbage\n\nnot a host!\n".to_vec();
    bytes.extend_from_slice(b"  Second.Example.COM.  \n");
    std::fs::write(&file, bytes).unwrap();
    let loaded = CertBudget::new(Some(file));
    assert!(loaded.is_approved("www.good.example.com"));
    assert!(loaded.is_approved("second.example.com"));
    assert_eq!(loaded.approved.lock().names.len(), 2);

    // A directory where the file should be: unreadable, starts empty.
    let unreadable = CertBudget::new(Some(dir.path().to_path_buf()));
    assert!(unreadable.approved.lock().names.is_empty());
}

#[tokio::test(start_paused = true)]
async fn approved_names_stop_being_recorded_at_the_bound() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(APPROVED_NAMES_FILE);
    let lines: String = (0..MAX_APPROVED_NAMES)
        .map(|i| format!("h{i}.example.com\n"))
        .collect();
    std::fs::write(&file, &lines).unwrap();
    let budget = CertBudget::new(Some(file.clone()));
    assert_eq!(budget.approved.lock().names.len(), MAX_APPROVED_NAMES);
    // Approved, but neither remembered nor written.
    assert!(budget.approve("over.example.com", false));
    assert!(!budget.is_approved("over.example.com"));
    assert_eq!(std::fs::read_to_string(&file).unwrap(), lines);
    // Still counted against the window.
    assert_eq!(budget.window.lock().new.len(), 1);
}

#[test]
fn parent_domain_is_the_name_minus_its_first_label() {
    assert_eq!(parent_domain("a.b.example.com"), Some("b.example.com"));
    assert_eq!(parent_domain("www.example.com"), Some("example.com"));
    assert_eq!(parent_domain("example.com"), None);
}

#[test]
fn the_probe_label_is_random_and_a_valid_label() {
    let a = random_label();
    let b = random_label();
    assert_ne!(a, b);
    for l in [&a, &b] {
        assert_eq!(l.len(), 16);
        assert!(
            l.bytes()
                .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        );
        assert!(normalize_hostname(&format!("{l}.example.com")).is_ok());
    }
}

// ---------------------------------------------------------------------------
// Isolation: only serving touches the serving caches
// ---------------------------------------------------------------------------

#[tokio::test(start_paused = true)]
async fn ask_and_check_never_touch_the_serving_caches() {
    let m = mock();
    m.map("app.example.com", 1, Duration::from_secs(300));
    let d = domains(&m);
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), d.clone());
    // Serving sees a verified mapping that has just expired.
    assert_eq!(d.resolve("app.example.com").await, Verdict::Verified(id(1)));
    tokio::time::advance(Duration::from_secs(301)).await;
    // The domain is now rejected, but only checks and handshakes see that.
    m.set_txt("_freenet.app.example.com", Err(DnsError::NotFound));
    assert!(!d.diagnose("app.example.com").await.verified);
    assert_eq!(
        ask_status(&router, "app.example.com").await,
        StatusCode::FORBIDDEN
    );
    let entry = d.positive.get("app.example.com").expect("left in place");
    assert!(
        !entry
            .serving_stale
            .load(std::sync::atomic::Ordering::Acquire)
    );
    assert!(d.negative.get("app.example.com").is_none());
    // Never-seen names leave no serving entry either.
    m.map("other.example.com", 2, Duration::from_secs(300));
    assert!(d.diagnose("other.example.com").await.verified);
    assert_eq!(
        ask_status(&router, "other.example.com").await,
        StatusCode::OK
    );
    assert!(d.positive.get("other.example.com").is_none());
    assert!(!d.is_verified("other.example.com"));
    // Serving's own lookup then sees the rejection.
    assert!(matches!(
        d.resolve("app.example.com").await,
        Verdict::Rejected(_)
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flood_of_handshakes_cannot_take_serving_permits() {
    let m = mock();
    for i in 0..=MAX_CONCURRENT_ASKS {
        m.map(&format!("h{i}-example.com"), 1, Duration::from_secs(300));
    }
    m.map("app.example.com", 9, Duration::from_secs(300));
    let d = domains_with(&m, 1, Duration::from_secs(60));
    d.target_addresses().await.unwrap();
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), d.clone());
    let gate = m.hold();
    let mut held = Vec::new();
    for i in 0..MAX_CONCURRENT_ASKS {
        let router = router.clone();
        let name = format!("h{i}-example.com");
        held.push(tokio::spawn(
            async move { ask_status(&router, &name).await },
        ));
    }
    spin_until("the handshakes hold every ask permit", || {
        d.ask.permits.available_permits() == 0
    })
    .await;
    // One more is refused at once, without a query.
    let extra = format!("h{MAX_CONCURRENT_ASKS}-example.com");
    assert_eq!(ask_status(&router, &extra).await, StatusCode::FORBIDDEN);
    assert_eq!(m.txt_calls(&format!("_freenet.{extra}")), 0);
    // Serving still has its permit and gets its answer.
    assert_eq!(d.serve.permits.available_permits(), 1);
    let serving = {
        let d = d.clone();
        tokio::spawn(async move { d.resolve("app.example.com").await })
    };
    spin_until("serving queries while the handshakes are held", || {
        m.txt_calls("_freenet.app.example.com") > 0
    })
    .await;
    gate.add_permits(1000);
    assert_eq!(serving.await.unwrap(), Verdict::Verified(id(9)));
    for h in held {
        assert_eq!(h.await.unwrap(), StatusCode::OK);
    }
}

#[tokio::test(start_paused = true)]
async fn a_cached_transient_failure_still_serves_a_mapping_within_its_grace() {
    let m = mock();
    m.map("app.example.com", 1, Duration::from_secs(300));
    let d = domains(&m);
    assert_eq!(d.resolve("app.example.com").await, Verdict::Verified(id(1)));
    tokio::time::advance(Duration::from_secs(301)).await;
    // Expired, not yet marked stale, with a fresh transient failure cached.
    d.negative.insert(
        "app.example.com".to_string(),
        Arc::new(CachedEntry::new(
            Verdict::Transient("SERVFAIL".into()),
            TRANSIENT_NEGATIVE_TTL,
            TRANSIENT_NEGATIVE_TTL,
        )),
    );
    let calls = m.txt_calls("_freenet.app.example.com");
    assert_eq!(d.resolve("app.example.com").await, Verdict::Verified(id(1)));
    assert_eq!(m.txt_calls("_freenet.app.example.com"), calls, "no lookup");
    assert!(
        d.is_verified("app.example.com"),
        "trusted while served stale"
    );
}

#[tokio::test(start_paused = true)]
async fn trust_outlasts_expiry_by_the_skew_only() {
    let m = mock();
    m.map("app.example.com", 1, Duration::from_secs(300));
    let d = domains(&m);
    assert_eq!(d.resolve("app.example.com").await, Verdict::Verified(id(1)));
    tokio::time::advance(Duration::from_secs(300) + TRUST_SKEW / 2).await;
    assert!(
        d.is_verified("app.example.com"),
        "an entry that expired after routing still passes the Host check"
    );
    tokio::time::advance(TRUST_SKEW).await;
    assert!(!d.is_verified("app.example.com"));
}

// ---------------------------------------------------------------------------
// Bounded DNS text
// ---------------------------------------------------------------------------

#[test]
fn dns_text_is_bounded() {
    assert_eq!(bound_text("short"), "short");
    let long = "é".repeat(MAX_DNS_TEXT);
    let cut = bound_text(&long);
    assert!(cut.len() <= MAX_DNS_TEXT + 3, "{}", cut.len());
    assert!(cut.ends_with("..."));
    assert!(long.starts_with(cut.trim_end_matches("...")));

    let huge = "x".repeat(10_000);
    match parse_txt_records(&[txt(&format!("contract={huge}"))]) {
        Err(TxtError::InvalidContract(v)) => assert!(v.len() <= MAX_DNS_TEXT + 3),
        other => panic!("{other:?}"),
    }
    let many: Vec<Vec<u8>> = (0..40u8)
        .map(|i| txt(&format!("contract={}", id(i))))
        .collect();
    match parse_txt_records(&many) {
        Err(TxtError::Ambiguous(ids)) => assert!(ids.len() <= MAX_DNS_ITEMS),
        other => panic!("{other:?}"),
    }
}

#[tokio::test]
async fn a_diagnosis_keeps_only_bounded_dns_text() {
    let m = mock();
    let records: Vec<Vec<u8>> = (0..40).map(|_| vec![b'z'; 5_000]).collect();
    m.set_txt(
        "_freenet.big.example.com",
        Ok(DnsAnswer {
            data: records,
            ttl: Duration::from_secs(300),
        }),
    );
    m.set_ip(
        "big.example.com",
        Err(DnsError::Transient("y".repeat(5_000))),
    );
    let d = domains(&m);
    let diag = d.diagnose("big.example.com").await;
    assert!(diag.txt_records.len() <= MAX_DNS_ITEMS);
    assert!(diag.txt_records.iter().all(|r| r.len() <= MAX_DNS_TEXT + 3));
    let err = diag.host_lookup_error.unwrap();
    assert!(err.len() <= MAX_DNS_TEXT + 3, "{}", err.len());
    assert!(
        diag.summary.len() < 2 * MAX_DNS_TEXT,
        "{}",
        diag.summary.len()
    );
}

// ---------------------------------------------------------------------------
// Smaller checks
// ---------------------------------------------------------------------------

#[tokio::test]
async fn the_ask_endpoint_refuses_a_request_relayed_by_the_custom_site() {
    let h = harness();
    let req = with_header(
        ask("127.0.0.1:7530", "app.example.com", Some("127.0.0.1:5")),
        CUSTOM_SITE_HEADER,
        "1",
    );
    let (status, _, _) = send(&h.router, req).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (status, _, _) = send(
        &h.router,
        ask("127.0.0.1:7530", "app.example.com", Some("127.0.0.1:5")),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "the same request without it");
}

#[tokio::test]
async fn the_verified_cache_stays_bounded_and_admits_a_fresh_entry() {
    let m = mock();
    let d = domains(&m);
    let verified = |name: &str| LookupReport {
        verdict: Verdict::Verified(id(1)),
        ttl: Duration::from_secs(300),
        diagnosis: DomainDiagnosis::new(name, &d.targets),
        cacheable: true,
    };
    let total = MAX_CACHE_ENTRIES as usize + 2_000;
    for i in 0..total {
        let name = format!("h{i}-example.com");
        d.store(&name, &verified(&name));
        if i % 1000 == 0 {
            d.positive.run_pending_tasks();
        }
    }
    d.positive.run_pending_tasks();
    assert!(
        d.positive.entry_count() <= MAX_CACHE_ENTRIES,
        "{} entries",
        d.positive.entry_count()
    );
    // The newest verification is admitted, so a host routed by `resolve` is
    // also trusted by the Host checks on the same request.
    let fresh = "fresh.example.com";
    d.store(fresh, &verified(fresh));
    d.positive.run_pending_tasks();
    assert!(
        d.is_verified(fresh),
        "a fresh verification must be admitted"
    );
    assert!(d.is_verified(&format!("h{}-example.com", total - 1)));
}

#[test]
fn hostnames_whose_txt_name_would_be_too_long_are_refused() {
    // 4 x 60 + 4 dots + "com" = 247 > 244.
    let label = "a".repeat(60);
    let too_long = format!("{label}.{label}.{label}.{label}.com");
    assert!(too_long.len() > MAX_CUSTOM_HOSTNAME_LEN);
    assert!(normalize_hostname(&too_long).is_err());
    let fits = format!("{label}.{label}.{label}.{}.com", "a".repeat(57));
    assert_eq!(fits.len(), MAX_CUSTOM_HOSTNAME_LEN);
    assert!(normalize_hostname(&fits).is_ok());
    assert!(format!("_freenet.{fits}").len() <= 253);
}

#[test]
fn clean_location_never_produces_a_protocol_relative_url() {
    let c = id(1).to_string();
    for tail in [
        "//evil.example/x",
        "///evil.example/x",
        "/\\evil.example/x",
        "/\\\\evil.example/x",
    ] {
        let loc = format!("/v1/contract/web/{c}{tail}");
        let out = clean_location(&loc, &c).unwrap();
        assert_eq!(out, "/evil.example/x", "{tail}");
    }
}

#[test]
fn reserved_paths_are_exactly_the_proxy_allowlist_plus_the_service_worker() {
    // KEEP IN SYNC with the web.freenet.org Caddy path allowlist; the service
    // worker is the one deliberate addition (see `is_reserved_path`).
    let reserved = [
        "/v1/contract/command",
        "/v2/contract/command",
        "/v1/version",
        "/v2/version",
        "/v1/hosted/export",
        "/v2/hosted/export",
        "/v1/hosted/migrate/mint",
        "/v2/hosted/migrate/mint",
        "/v1/hosted/migrate/pull",
        "/v2/hosted/migrate/pull",
        "/freenet-notify-sw.js",
        "/permission/x",
        "/permission/events/ws",
    ];
    for p in reserved {
        assert!(is_reserved_path(p), "{p}");
    }
    for p in [
        "/",
        "/permission",
        "/v1/hosted/domains",
        "/v1/hosted/domains/check",
        AUTHORIZE_PATH,
        "/v1/hosted/import",
        "/v3/version",
        "/v1/version/",
        "/v1/contract/web/x/",
        "/peer/x",
        "/freenet-notify-sw.js.map",
    ] {
        assert!(!is_reserved_path(p), "{p}");
    }
}

#[tokio::test]
async fn a_followed_link_to_another_contract_goes_to_the_public_origin() {
    let h = harness();
    let other = id(2);
    let uri = format!("/v1/contract/web/{other}/page?x=1");
    let doc = with_header(
        with_header(get("app.example.com", &uri), "sec-fetch-dest", "document"),
        "sec-fetch-mode",
        "navigate",
    );
    let (status, headers, _) = send(&h.router, doc).await;
    assert_eq!(status, StatusCode::FOUND);
    assert_eq!(
        headers.get(header::LOCATION).unwrap(),
        &format!("https://{TARGET}{uri}")
    );
    // Only `Sec-Fetch-Dest: document` counts. An iframe navigation (mode
    // `navigate`, destination `iframe`), a navigation with no destination,
    // and fetches all stay 404.
    for pairs in [
        &[("sec-fetch-dest", "iframe"), ("sec-fetch-mode", "navigate")][..],
        &[("sec-fetch-mode", "navigate")][..],
        &[("sec-fetch-dest", "script")][..],
        &[("sec-fetch-mode", "cors")][..],
    ] {
        let mut req = get("app.example.com", &uri);
        for (k, v) in pairs {
            req = with_header(req, k, v);
        }
        let (status, headers, _) = send(&h.router, req).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{pairs:?}");
        assert!(headers.get(header::LOCATION).is_none());
    }
    // A POST navigation is never redirected.
    let post = axum::http::Request::builder()
        .method("POST")
        .uri(&uri)
        .header(header::HOST, "app.example.com")
        .header("sec-fetch-dest", "document")
        .body(Body::empty())
        .unwrap();
    assert_eq!(send(&h.router, post).await.0, StatusCode::NOT_FOUND);
    assert_eq!(h.hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn the_source_filter_and_trace_layer_run_before_custom_domains() {
    let m = mock();
    m.map("app.example.com", 1, Duration::from_secs(300));
    let hits = Arc::new(AtomicUsize::new(0));
    let router = crate::server::apply_outer_layers(
        wrap_router(echo_router(hits.clone()), domains(&m)),
        true,
        crate::server::AllowedSourceCidrs::default(),
    );
    let from = |peer: &str, host: &str| {
        let mut req = get(host, "/");
        req.extensions_mut()
            .insert(ConnectInfo::<SocketAddr>(peer.parse().unwrap()));
        req
    };
    for host in ["app.example.com", "unmapped.example.com", TARGET] {
        let (status, _, _) = send(&router, from("8.8.8.8:5000", host)).await;
        assert_eq!(status, StatusCode::FORBIDDEN, "public source, {host}");
    }
    assert_eq!(
        m.txt_calls("_freenet.app.example.com"),
        0,
        "no DNS for a refused source"
    );
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    let (status, _, _) = send(&router, from("192.168.1.2:5000", "app.example.com")).await;
    assert_eq!(status, StatusCode::OK, "private source is served");
}

#[test]
fn only_public_unicast_addresses_are_reported() {
    use page::is_public_unicast;
    for a in [
        "1.1.1.1",
        "8.8.4.4",
        "2606:4700::1111",
        "2a00:1450::1",
        "::ffff:1.1.1.1",
    ] {
        assert!(is_public_unicast(a.parse().unwrap()), "{a}");
    }
    for a in [
        "10.0.0.1",
        "172.16.0.1",
        "192.168.1.1",
        "127.0.0.1",
        "169.254.1.1",
        "100.64.0.1",
        "0.0.0.0",
        "0.1.2.3",
        "192.0.0.8",
        "192.0.2.1",
        "198.51.100.7",
        "203.0.113.10",
        "198.18.0.1",
        "224.0.0.1",
        "240.0.0.1",
        "255.255.255.255",
        "::1",
        "::",
        "2002:c0a8:101::1",
        "fc00::1",
        "fd12::1",
        "fe80::1",
        "ff02::1",
        "2001:db8::1",
        "2001::1",
        "::ffff:10.0.0.1",
        "64:ff9b::1",
    ] {
        assert!(!is_public_unicast(a.parse().unwrap()), "{a}");
    }
}

#[tokio::test]
async fn check_reports_public_addresses_and_withholds_private_ones() {
    let m = mock();
    m.map("mixed.example.com", 1, Duration::from_secs(300));
    m.set_ip(
        "mixed.example.com",
        Ok(DnsAnswer {
            data: vec!["1.1.1.1".parse().unwrap(), "10.1.2.3".parse().unwrap()],
            ttl: Duration::from_secs(300),
        }),
    );
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), domains(&m));
    let (_, _, v) = check_json(&router, TARGET, "mixed.example.com").await;
    assert_eq!(v["host_addresses"], serde_json::json!(["1.1.1.1"]), "{v}");
    assert_eq!(v["host_addresses_withheld"], 1);
    assert_eq!(v["points_status"], "elsewhere");
    assert!(!v.to_string().contains("10.1.2.3"));
}

#[test]
fn hickory_errors_are_classified_definite_or_transient() {
    use hickory_resolver::net::{NetError, NoRecords};
    use hickory_resolver::proto::op::{Query, ResponseCode};
    use hickory_resolver::proto::rr::{Name, RecordType};
    let q = || {
        Query::query(
            Name::from_ascii("_freenet.example.com.").unwrap(),
            RecordType::TXT,
        )
    };
    let nx: NetError = NoRecords::new(q(), ResponseCode::NXDomain).into();
    let nodata: NetError = NoRecords::new(q(), ResponseCode::NoError).into();
    assert_eq!(classify_hickory_error(&nx), DnsError::NotFound);
    assert_eq!(classify_hickory_error(&nodata), DnsError::NotFound);
    // Transient, with a fixed category: never hickory's own text, which can
    // carry server-provided strings.
    for (e, want) in [
        (
            NetError::Dns(hickory_resolver::net::DnsError::ResponseCode(
                ResponseCode::ServFail,
            )),
            "the DNS server answered Server Failure",
        ),
        (
            NetError::Dns(hickory_resolver::net::DnsError::ResponseCode(
                ResponseCode::Refused,
            )),
            "the DNS server answered Query Refused",
        ),
        (NetError::Timeout, "DNS query timed out"),
        (NetError::NoConnections, "no DNS server could be reached"),
        (
            NetError::from(std::io::Error::other("secret <b>detail</b>")),
            "network error reaching the DNS server",
        ),
        (NetError::Msg("server said <script>".into()), "DNS error"),
    ] {
        assert_eq!(
            classify_hickory_error(&e),
            DnsError::Transient(want.to_string()),
            "{e}"
        );
    }
}

/// A lookup's TTL is the smallest of its records' TTLs, so a CNAME in the
/// chain with a short TTL bounds the cached mapping. hickory serves cached
/// answers with record TTLs already reduced to the time remaining.
#[test]
fn an_answer_ttl_is_the_smallest_record_ttl() {
    use hickory_resolver::proto::rr::rdata::{A, CNAME};
    use hickory_resolver::proto::rr::{Name, RData, Record};
    let name = Name::from_ascii("app.example.com.").unwrap();
    let target = Name::from_ascii("try.freenet.org.").unwrap();
    let records = [
        Record::from_rdata(name.clone(), 600, RData::CNAME(CNAME(target.clone()))),
        Record::from_rdata(target.clone(), 45, RData::A(A::new(192, 0, 2, 1))),
        Record::from_rdata(target, 3000, RData::A(A::new(192, 0, 2, 2))),
    ];
    assert_eq!(answer_ttl(&records), Duration::from_secs(45));
    assert_eq!(answer_ttl(&records[..1]), Duration::from_secs(600));
    assert_eq!(answer_ttl(&[]), Duration::ZERO);
}

#[test]
fn a_txt_record_split_into_strings_is_joined() {
    use hickory_resolver::proto::rr::rdata::TXT;
    let full = id(7).to_string();
    let (a, b) = full.split_at(10);
    let txt = TXT::try_new(
        [format!("contract={a}"), b.to_string()]
            .into_iter()
            .map(|s| s.into_bytes()),
    )
    .unwrap();
    let joined = join_txt_strings(&txt.txt_data);
    assert_eq!(joined, format!("contract={full}").into_bytes());
    assert_eq!(parse_txt_records(&[joined]), Ok(id(7)));
}

#[tokio::test(start_paused = true)]
async fn origin_trust_ends_after_expiry_plus_grace_and_on_txt_removal() {
    let m = mock();
    m.map("app.example.com", 1, Duration::from_secs(300));
    m.map("gone.example.com", 2, Duration::from_secs(300));
    let d = domains(&m);
    let allowed =
        crate::server::AllowedHosts::new((*static_hosts()).clone()).with_custom_domains(d.clone());
    let trusted = |host: &str| {
        let mut h = HeaderMap::new();
        h.insert(header::HOST, host.parse().unwrap());
        crate::server::client_api::is_origin_trusted(
            &h,
            &format!("https://{host}"),
            Some(&allowed),
            None,
        )
    };
    d.resolve("app.example.com").await;
    d.resolve("gone.example.com").await;
    assert!(trusted("app.example.com") && trusted("gone.example.com"));

    // Both expire; app's refresh fails transiently (served stale), gone's
    // TXT record is removed.
    tokio::time::advance(Duration::from_secs(301) + TRUST_SKEW).await;
    assert!(!trusted("app.example.com"), "expired and not refreshed");
    m.set_txt(
        "_freenet.app.example.com",
        Err(DnsError::Transient("SERVFAIL".into())),
    );
    m.set_txt("_freenet.gone.example.com", Err(DnsError::NotFound));
    d.resolve("app.example.com").await;
    d.resolve("gone.example.com").await;
    assert!(trusted("app.example.com"), "served stale");
    assert!(
        !trusted("gone.example.com"),
        "TXT removed: trust ends at once"
    );

    tokio::time::advance(STALE_GRACE).await;
    assert!(!trusted("app.example.com"), "grace over");
}

/// The browser tests' static DNS must never be in a release binary. It is
/// compiled only under `all(debug_assertions, feature = "testing")`: release
/// builds have `debug_assertions` off (and no profile in the workspace turns
/// it on), and the shipped binaries do not enable `testing`. This pins every
/// place the module is declared or reached, so a widened cfg or a new
/// ungated caller fails here.
#[test]
fn the_test_dns_override_exists_only_in_debug_testing_builds() {
    const GATE: &str = r#"#[cfg(all(debug_assertions, feature = "testing"))]"#;
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let read = |rel: &str| std::fs::read_to_string(src.join(rel)).unwrap();

    // Each reach into the module sits directly under the gate: the line
    // before the item that contains it is exactly the cfg attribute.
    let gated_item = |file: &str, item: &str| {
        let text = read(file);
        let lines: Vec<&str> = text.lines().collect();
        let at = lines
            .iter()
            .position(|l| l.trim_start().starts_with(item))
            .unwrap_or_else(|| panic!("{item:?} not found in {file}"));
        assert_eq!(
            lines[at - 1].trim(),
            GATE,
            "{file}: `{item}` must be directly under {GATE}"
        );
    };
    gated_item("server/custom_domains.rs", "pub(crate) mod test_dns;");
    gated_item(
        "server.rs",
        "fn custom_domains_test_dns() -> Option<Arc<dyn custom_domains::DnsResolver>> {",
    );
    gated_item("lib.rs", "pub fn install_custom_domain_test_dns(");

    // No other file names the module.
    let mut stack = vec![src.clone()];
    let mut users = Vec::new();
    while let Some(dir) = stack.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else if path.extension().is_some_and(|e| e == "rs") {
                let text = std::fs::read_to_string(&path).unwrap();
                if text.contains("test_dns::") {
                    users.push(path.strip_prefix(&src).unwrap().display().to_string());
                }
            }
        }
    }
    users.sort();
    assert_eq!(
        users,
        ["lib.rs", "server.rs", "server/custom_domains/tests.rs"],
        "only the two gated callers (and this test) may reach test_dns"
    );
    // ...and each of those two reaches it once, inside the gated item.
    for (file, item) in [
        ("server.rs", "fn custom_domains_test_dns()"),
        ("lib.rs", "pub fn install_custom_domain_test_dns("),
    ] {
        let text = read(file);
        assert_eq!(text.matches("test_dns::").count(), 1, "{file}");
        let item_at = text.find(item).unwrap();
        let use_at = text.find("test_dns::").unwrap();
        assert!(
            use_at > item_at && use_at - item_at < 400,
            "{file}: the call must be inside `{item}`"
        );
    }

    // No workspace profile turns debug assertions on.
    let manifest = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.toml"),
    )
    .unwrap();
    assert!(
        !manifest
            .lines()
            .map(str::trim)
            .any(|l| !l.starts_with('#') && l.replace(' ', "").starts_with("debug-assertions=true")),
        "a workspace profile enables debug-assertions"
    );
}

// ---------------------------------------------------------------------------
// Round 3
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_busy_ask_lane_does_not_block_a_renewal() {
    let m = mock();
    for i in 0..MAX_CONCURRENT_ASKS {
        m.map(&format!("h{i}-example.com"), 1, Duration::from_secs(300));
    }
    m.map("old.example.com", 2, Duration::from_secs(300));
    m.map("new.example.com", 3, Duration::from_secs(300));
    let d = domains(&m);
    d.target_addresses().await.unwrap();
    // Approved before (for example by an earlier run of the node).
    assert!(d.cert_budget.approve("old.example.com", false));
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), d.clone());
    let gate = m.hold();
    let mut held = Vec::new();
    for i in 0..MAX_CONCURRENT_ASKS {
        let router = router.clone();
        let name = format!("h{i}-example.com");
        held.push(tokio::spawn(
            async move { ask_status(&router, &name).await },
        ));
    }
    spin_until("a flood holds every ask permit", || {
        d.ask.permits.available_permits() == 0
    })
    .await;
    assert_eq!(
        ask_status(&router, "old.example.com").await,
        StatusCode::OK,
        "a renewal goes through while the lane is busy"
    );
    assert_eq!(
        ask_status(&router, "new.example.com").await,
        StatusCode::FORBIDDEN,
        "a new name does not"
    );
    gate.add_permits(1000);
    for h in held {
        h.await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn only_a_definite_rejection_refuses_an_approved_name() {
    let m = mock();
    let d = domains(&m);
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), d.clone());
    assert!(d.cert_budget.approve("old.example.com", false));
    // The names resolve; only their TXT lookups fail.
    m.map("old.example.com", 2, Duration::from_secs(300));
    m.map("new.example.com", 3, Duration::from_secs(300));
    m.set_txt(
        "_freenet.old.example.com",
        Err(DnsError::Transient("SERVFAIL".into())),
    );
    assert_eq!(ask_status(&router, "old.example.com").await, StatusCode::OK);
    // The removed record is a definite answer once the transient result
    // cached by the ask lane has expired.
    tokio::time::advance(TRANSIENT_NEGATIVE_TTL + Duration::from_secs(1)).await;
    m.set_txt("_freenet.old.example.com", Err(DnsError::NotFound));
    assert_eq!(
        ask_status(&router, "old.example.com").await,
        StatusCode::FORBIDDEN
    );
    // A name never approved is refused on a transient failure.
    m.set_txt(
        "_freenet.new.example.com",
        Err(DnsError::Transient("SERVFAIL".into())),
    );
    assert_eq!(
        ask_status(&router, "new.example.com").await,
        StatusCode::FORBIDDEN
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_asks_for_one_new_name_count_it_once() {
    let m = mock();
    m.map("www.once.example.org", 1, Duration::from_secs(300));
    let d = domains(&m);
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), d.clone());
    // Hold the lookups so both asks reach `approve` together.
    let gate = m.hold();
    let asks: Vec<_> = (0..2)
        .map(|_| {
            let router = router.clone();
            tokio::spawn(async move { ask_status(&router, "www.once.example.org").await })
        })
        .collect();
    gate.add_permits(1000);
    for a in asks {
        assert_eq!(a.await.unwrap(), StatusCode::OK);
    }
    assert_eq!(d.cert_budget.window.lock().new.len(), 1);
    // And directly: approving an approved name never touches the window.
    assert!(d.cert_budget.approve("www.once.example.org", false));
    assert!(d.cert_budget.approve("www.once.example.org", true));
    let w = d.cert_budget.window.lock();
    assert_eq!(w.new.len(), 1);
    assert!(w.wildcard.is_empty());
}

#[tokio::test]
async fn approved_names_are_appended_one_whole_line_each() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join(APPROVED_NAMES_FILE);
    let budget = Arc::new(CertBudget::new(Some(file.clone())));
    let threads: Vec<_> = (0..NEW_CERTS_PER_WINDOW)
        .map(|i| {
            let budget = budget.clone();
            std::thread::spawn(move || budget.approve(&format!("n{i}-example.com"), false))
        })
        .collect();
    for t in threads {
        assert!(t.join().unwrap());
    }
    let text = std::fs::read_to_string(&file).unwrap();
    let mut lines: Vec<&str> = text.lines().collect();
    lines.sort_unstable();
    let mut want: Vec<String> = (0..NEW_CERTS_PER_WINDOW)
        .map(|i| format!("n{i}-example.com"))
        .collect();
    want.sort_unstable();
    assert_eq!(lines, want);
    assert!(text.ends_with('\n'));
}

#[tokio::test(start_paused = true)]
async fn moka_keeps_a_positive_entry_through_its_grace_and_others_for_their_ttl() {
    use moka::Expiry;
    let m = mock();
    m.map("app.example.com", 1, Duration::from_secs(300));
    let d = domains(&m);
    let expiry = |e: &Arc<CachedEntry>| {
        EntryExpiry.expire_after_create(&String::new(), e, tokio::time::Instant::now().into_std())
    };
    assert_eq!(d.resolve("app.example.com").await, Verdict::Verified(id(1)));
    let pos = d.positive.get("app.example.com").unwrap();
    assert_eq!(expiry(&pos), Some(Duration::from_secs(300) + STALE_GRACE));
    assert!(matches!(
        d.resolve("none.example.com").await,
        Verdict::Rejected(_)
    ));
    let neg = d.negative.get("none.example.com").unwrap();
    assert_eq!(expiry(&neg), Some(DEFINITE_NEGATIVE_TTL));
    d.ask_verdict("app.example.com").await;
    let ask = d.ask_cache.get("app.example.com").unwrap();
    assert_eq!(expiry(&ask), Some(Duration::from_secs(300)));
    assert_eq!(
        EntryExpiry.expire_after_update(
            &String::new(),
            &pos,
            tokio::time::Instant::now().into_std(),
            None
        ),
        expiry(&pos)
    );
}

// ---------------------------------------------------------------------------
// One registered domain cannot take a whole shared pool or budget
// ---------------------------------------------------------------------------

/// `n` mapped names under the one registered domain `zone`.
fn map_in_zone(m: &MockDns, zone: &str, n: usize) -> Vec<String> {
    (0..n)
        .map(|i| {
            let name = format!("h{i}.s{i}.{zone}");
            m.map(&name, 1, Duration::from_secs(300));
            name
        })
        .collect()
}

/// Start an `ask` (Ask), request (Serve) or check for each name with DNS held,
/// and report how many permits of that pool they end up holding.
async fn permits_held_by_one_zone(kind: LaneKind) -> usize {
    let m = mock();
    let names = map_in_zone(&m, "slow.co.uk", 12);
    let d = domains_with(&m, MAX_CONCURRENT_LOOKUPS, Duration::from_secs(60));
    d.target_addresses().await.unwrap();
    let total = d.lane(kind).permits.available_permits();
    let gate = m.hold();
    let held: Vec<_> = names
        .into_iter()
        .map(|name| {
            let d = d.clone();
            tokio::spawn(async move { d.lookup_shared(name, kind).await })
        })
        .collect();
    spin_until("every lookup has started or been refused", || {
        let refused = held.iter().filter(|h| h.is_finished()).count();
        refused + d.lane(kind).inflight.len() == held.len()
    })
    .await;
    let taken = total - d.lane(kind).permits.available_permits();
    // Another registered domain under the same public suffix is unaffected.
    m.map("app.other.co.uk", 9, Duration::from_secs(300));
    let other = {
        let d = d.clone();
        tokio::spawn(async move { d.lookup_shared("app.other.co.uk".into(), kind).await })
    };
    spin_until("another domain gets a lookup", || {
        m.txt_calls("_freenet.app.other.co.uk") > 0
    })
    .await;
    gate.add_permits(1000);
    assert_eq!(other.await.unwrap().verdict, Verdict::Verified(id(9)));
    for h in held {
        h.await.unwrap();
    }
    // The zone's slots are returned once its lookups end.
    let again = d.lookup_shared("h0.s0.slow.co.uk".into(), kind).await;
    assert_eq!(again.verdict, Verdict::Verified(id(1)));
    spin_until("no domain holds a slot", || d.lane(kind).held.is_empty()).await;
    taken
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_domain_cannot_fill_the_ask_pool() {
    assert_eq!(permits_held_by_one_zone(LaneKind::Ask).await, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_domain_cannot_fill_the_serving_pool() {
    assert_eq!(permits_held_by_one_zone(LaneKind::Serve).await, 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_domain_cannot_fill_the_check_pool() {
    assert_eq!(permits_held_by_one_zone(LaneKind::Check).await, 2);
}

#[tokio::test(start_paused = true)]
async fn one_domain_cannot_use_up_the_hourly_new_certificate_budget() {
    let m = mock();
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), domains(&m));
    let names = map_in_zone(&m, "greedy.com", 6);
    for name in &names[..5] {
        assert_eq!(ask_status(&router, name).await, StatusCode::OK, "{name}");
    }
    assert_eq!(ask_status(&router, &names[5]).await, StatusCode::FORBIDDEN);
    m.map("app.modest.com", 2, Duration::from_secs(300));
    assert_eq!(ask_status(&router, "app.modest.com").await, StatusCode::OK);
    // Approved names still renew, and the window ends.
    assert_eq!(ask_status(&router, &names[0]).await, StatusCode::OK);
    tokio::time::advance(NEW_CERT_WINDOW + Duration::from_secs(1)).await;
    assert_eq!(ask_status(&router, &names[5]).await, StatusCode::OK);
}

#[tokio::test(start_paused = true)]
async fn the_ask_lookups_one_domain_can_cause_are_rate_limited() {
    let m = mock();
    let d = domains(&m);
    m.map("old.flooded.com", 2, Duration::from_secs(300));
    assert!(d.cert_budget.approve("old.flooded.com", false));
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), d);
    let queries = || m.txt_calls.lock().values().sum::<usize>();
    // Many unknown names under one domain.
    for i in 0..100 {
        let name = format!("r{i}.flooded.com");
        assert_eq!(ask_status(&router, &name).await, StatusCode::FORBIDDEN);
    }
    assert_eq!(queries(), 30, "DNS queries sent for one domain in a minute");
    assert_eq!(
        ask_status(&router, "old.flooded.com").await,
        StatusCode::OK,
        "an approved name renews while its domain is limited"
    );
    m.map("app.quiet.com", 3, Duration::from_secs(300));
    assert_eq!(ask_status(&router, "app.quiet.com").await, StatusCode::OK);
    tokio::time::advance(Duration::from_secs(61)).await;
    m.map("late.flooded.com", 4, Duration::from_secs(300));
    assert_eq!(
        ask_status(&router, "late.flooded.com").await,
        StatusCode::OK
    );
}

/// A name that has not served a request gets a bounded number of repeat
/// approvals.
#[tokio::test(start_paused = true)]
async fn a_name_that_keeps_asking_stops_being_approved_for_the_hour() {
    let m = mock();
    m.map("app.broken.com", 1, Duration::from_secs(300));
    m.map("app.healthy.com", 2, Duration::from_secs(300));
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), domains(&m));
    for _ in 0..10 {
        assert_eq!(ask_status(&router, "app.broken.com").await, StatusCode::OK);
    }
    assert_eq!(
        ask_status(&router, "app.broken.com").await,
        StatusCode::FORBIDDEN
    );
    assert_eq!(ask_status(&router, "app.healthy.com").await, StatusCode::OK);
    tokio::time::advance(NEW_CERT_WINDOW + Duration::from_secs(1)).await;
    assert_eq!(ask_status(&router, "app.broken.com").await, StatusCode::OK);
}

#[tokio::test(start_paused = true)]
async fn the_approvals_for_one_domain_are_bounded_across_its_names() {
    let m = mock();
    let d = domains(&m);
    let names = map_in_zone(&m, "failing.com", 13);
    for name in &names {
        d.cert_budget.approved.lock().names.insert(name.clone());
    }
    m.map("app.healthy.com", 2, Duration::from_secs(300));
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), d);
    let mut approved = 0;
    for name in &names {
        for _ in 0..5 {
            if ask_status(&router, name).await == StatusCode::OK {
                approved += 1;
            }
        }
    }
    // Each name's first approval, and 30 repeats.
    assert_eq!(approved, 43);
    assert_eq!(ask_status(&router, "app.healthy.com").await, StatusCode::OK);
}

fn relayed(host: &str) -> axum::http::Request<Body> {
    axum::http::Request::builder()
        .uri("/")
        .header(header::HOST, host)
        .header(CUSTOM_SITE_HEADER, "1")
        .extension(ConnectInfo::<SocketAddr>(
            "127.0.0.1:50000".parse().unwrap(),
        ))
        .body(Body::empty())
        .unwrap()
}

/// A refused renewal makes the front end drop a certificate that is still
/// valid, so a name that has served a request is never capped, also after a
/// restart.
#[tokio::test(start_paused = true)]
async fn a_name_that_has_served_requests_is_never_capped() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("certs.txt");
    let m = mock();
    let names = map_in_zone(&m, "busy.com", 70);
    let d = domains_with_file(&m, &file);
    for name in &names {
        d.cert_budget.approved.lock().names.insert(name.clone());
    }
    std::fs::write(&file, names.join("\n") + "\n").unwrap();
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), d);
    for name in &names {
        send(&router, relayed(name)).await;
        send(&router, relayed(name)).await;
    }
    for name in &names {
        assert_eq!(ask_status(&router, name).await, StatusCode::OK, "{name}");
    }
    for _ in 0..30 {
        assert_eq!(ask_status(&router, &names[0]).await, StatusCode::OK);
    }
    assert_eq!(
        std::fs::read_to_string(&file).unwrap().lines().count(),
        140,
        "each served name is recorded once"
    );

    let router = wrap_router(
        echo_router(Arc::new(AtomicUsize::new(0))),
        domains_with_file(&m, &file),
    );
    for _ in 0..30 {
        assert_eq!(ask_status(&router, &names[0]).await, StatusCode::OK);
    }
}

#[tokio::test(start_paused = true)]
async fn repeat_approvals_of_unserved_names_are_bounded_overall() {
    let m = mock();
    let d = domains(&m);
    let mut names = Vec::new();
    for zone in ["one.com", "two.com", "three.com"] {
        names.extend(map_in_zone(&m, zone, 9));
    }
    for name in &names {
        d.cert_budget.approved.lock().names.insert(name.clone());
    }
    m.map("app.healthy.com", 2, Duration::from_secs(300));
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), d);
    let mut approved = 0;
    for name in &names {
        for _ in 0..10 {
            if ask_status(&router, name).await == StatusCode::OK {
                approved += 1;
            }
        }
    }
    // A new name still gets its first approval.
    assert_eq!(ask_status(&router, "app.healthy.com").await, StatusCode::OK);
    assert_eq!(approved, 27 + 60);
}

#[tokio::test(start_paused = true)]
async fn only_the_local_custom_site_marks_a_name_as_served() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("certs.txt");
    let m = mock();
    m.map("app.example.com", 1, Duration::from_secs(300));
    let d = domains_with_file(&m, &file);
    d.cert_budget
        .approved
        .lock()
        .names
        .insert("app.example.com".into());
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), d);
    let served = || std::fs::read_to_string(&file).is_ok_and(|s| s.contains("served "));

    let mut remote = relayed("app.example.com");
    remote.extensions_mut().insert(ConnectInfo::<SocketAddr>(
        "203.0.113.5:50000".parse().unwrap(),
    ));
    send(&router, remote).await;
    let mut unmarked = relayed("app.example.com");
    unmarked.headers_mut().remove(CUSTOM_SITE_HEADER);
    send(&router, unmarked).await;
    assert!(!served());

    send(&router, relayed("app.example.com")).await;
    assert!(served(), "positive control");
}
