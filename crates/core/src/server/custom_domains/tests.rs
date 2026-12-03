use super::*;

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};

use axum::body::Body;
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
}

impl MockDns {
    fn set_txt(&self, name: &str, r: TxtResult) {
        self.txt.lock().insert(name.to_string(), r);
    }
    fn set_ip(&self, name: &str, r: IpResult) {
        self.ip.lock().insert(name.to_string(), r);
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
            m.txt
                .lock()
                .get(&name)
                .cloned()
                .unwrap_or(Err(DnsError::NotFound))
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

    tokio::time::advance(Duration::from_secs(2)).await;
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
    // Let every task reach the shared future before the query completes.
    while m.txt_calls("_freenet.busy.example.com") == 0 {
        tokio::task::yield_now().await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    gate.add_permits(1000);
    for t in tasks {
        assert_eq!(t.await.unwrap(), Verdict::Verified(id(1)));
    }
    assert_eq!(m.txt_calls("_freenet.busy.example.com"), 1);
    assert_eq!(m.ip_calls("busy.example.com"), 1);
    assert!(d.inflight.is_empty(), "the in-flight entry is removed");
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
    let started = std::time::Instant::now();
    let v = d.resolve("b.example.com").await;
    assert!(matches!(v, Verdict::Transient(_)), "{v:?}");
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "fail fast, no queueing"
    );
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
async fn diagnose_does_a_fresh_lookup_and_refreshes_the_cache() {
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
    assert!(d.is_verified("fix.example.com"), "cache refreshed");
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
        assert_eq!(status, StatusCode::FORBIDDEN, "{hdr}");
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
    // Cached for the following request.
    send(&h.router, get("fresh.example.com", "/")).await;
    assert_eq!(h.dns.txt_calls("_freenet.fresh.example.com"), 1);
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
    let (_, _, v) = check_json(&h.router, TARGET, "away.example.com").await;
    assert_eq!(v["host_addresses"][0], OTHER_IP);
    assert_eq!(v["target_addresses"][0], TARGET_IP);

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn check_endpoint_is_bounded_by_the_lookup_semaphore() {
    let dns = mock();
    dns.map("a.example.com", 1, Duration::from_secs(300));
    dns.map("b.example.com", 2, Duration::from_secs(300));
    let d = domains_with(&dns, 1, Duration::from_secs(60));
    d.target_addresses().await.unwrap();
    let router = wrap_router(echo_router(Arc::new(AtomicUsize::new(0))), d);
    let gate = dns.hold();
    let held = {
        let router = router.clone();
        tokio::spawn(async move { check_json(&router, TARGET, "a.example.com").await })
    };
    while dns.txt_calls("_freenet.a.example.com") == 0 {
        tokio::task::yield_now().await;
    }
    let (status, _, v) = check_json(&router, TARGET, "b.example.com").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(v["transient"], true, "{v}");
    assert_eq!(v["txt_status"], "not_checked");
    assert_eq!(
        dns.txt_calls("_freenet.b.example.com"),
        0,
        "fails fast, no query"
    );
    gate.add_permits(1000);
    assert_eq!(held.await.unwrap().2["verified"], true);
}

#[test]
fn page_html_escaping() {
    assert_eq!(
        page::escape_html_for_test("<a href=\"x\">'&'</a>"),
        "&lt;a href=&quot;x&quot;&gt;&#39;&amp;&#39;&lt;/a&gt;"
    );
}
