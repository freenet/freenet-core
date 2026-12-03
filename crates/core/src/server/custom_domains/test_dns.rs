//! Static DNS answers for the custom-domain browser tests
//! (`crates/core/tests/playwright_shell.rs`).
//!
//! This module exists only in a debug build with the `testing` feature (see
//! its `mod` declaration in `custom_domains.rs`), so a release binary cannot
//! contain it and no configuration or environment variable can select it.
//! A test installs it with
//! `freenet::dev_tool::install_custom_domain_test_dns` before starting a
//! node; `server::build_custom_domains` then uses it in place of the system
//! resolver. Pinned by
//! `tests::the_test_dns_override_exists_only_in_debug_testing_builds`.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::FutureExt;
use futures::future::BoxFuture;

use super::{DnsAnswer, DnsError, DnsResolver};

/// Every name resolves to 127.0.0.1, so each mapped host "points at" every
/// target. `_freenet.<host>` answers `contract=<id>` for each mapped host.
struct StaticTestDns {
    contracts: HashMap<String, String>,
}

static INSTALLED: Mutex<Option<Arc<StaticTestDns>>> = Mutex::new(None);

const TTL: Duration = Duration::from_secs(300);

/// Install the static answers: `(hostname, contract instance id)` pairs.
pub(crate) fn install(mappings: Vec<(String, String)>) {
    let dns = StaticTestDns {
        contracts: mappings
            .into_iter()
            .map(|(host, id)| (format!("_freenet.{}", host.to_ascii_lowercase()), id))
            .collect(),
    };
    *INSTALLED.lock().unwrap_or_else(|e| e.into_inner()) = Some(Arc::new(dns));
}

/// The installed resolver, if a test installed one.
pub(crate) fn installed() -> Option<Arc<dyn DnsResolver>> {
    let dns = INSTALLED
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .clone()?;
    Some(dns)
}

impl DnsResolver for StaticTestDns {
    fn lookup_txt(
        &self,
        name: String,
    ) -> BoxFuture<'static, Result<DnsAnswer<Vec<Vec<u8>>>, DnsError>> {
        let r = match self.contracts.get(&name) {
            Some(id) => Ok(DnsAnswer {
                data: vec![format!("contract={id}").into_bytes()],
                ttl: TTL,
            }),
            None => Err(DnsError::NotFound),
        };
        async move { r }.boxed()
    }

    fn lookup_ip(
        &self,
        _name: String,
    ) -> BoxFuture<'static, Result<DnsAnswer<Vec<IpAddr>>, DnsError>> {
        async move {
            Ok(DnsAnswer {
                data: vec![IpAddr::V4(Ipv4Addr::LOCALHOST)],
                ttl: TTL,
            })
        }
        .boxed()
    }
}
