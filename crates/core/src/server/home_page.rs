//! Homepage served at `/` when a user navigates to their local Freenet node.
//!
//! Renders a tabbed dashboard with an Apps view (links to apps, data import,
//! and app permissions) as the default tab and node diagnostics (connection
//! status, peers, data transfer, hosting decisions, ban list, subscriptions,
//! and operation stats) under the Diagnostics tab. Styled to match the global
//! telemetry dashboard.

mod assets;
mod cards;
mod charts;
mod contract_detail;
mod estimator;
mod favicon;
mod known_apps;
mod peer_detail;
mod routing;

use axum::extract::Path;
use axum::response::{Html, IntoResponse};

// Re-exported so child submodules can reach them via `use super::*;`.
// Safe to re-export at pub(super) because they are pub in their origin.
pub(super) use crate::node::network_status::{self, format_ago, format_duration, html_escape};
pub(super) use std::fmt::Write;

use assets::{CSS, JS};
use cards::{
    build_ban_list_card, build_contracts_card, build_counters_card, build_hosting_card,
    build_ops_card, build_peers_card, build_status_card,
};
use contract_detail::contract_detail_html;
use favicon::{build_dashboard_title, build_favicon_data_uri};
use peer_detail::peer_detail_html;
use routing::routing_html;

/// Freenet rabbit silhouette SVG path, derived from freenet_logo.svg.
/// Used for the favicon with a solid color fill (no gradient) so the
/// connection status color is immediately visible at favicon size.
/// Kept in root (not favicon.rs) so `path_handlers.rs` can reach it as
/// `super::home_page::RABBIT_SVG_PATH` without an extra re-export.
pub(super) const RABBIT_SVG_PATH: &str = concat!(
    "M358.864 40.470C358.605 40.728 354.143 42.467 348.947 44.334",
    "C284.621 67.446 232.573 113.729 201.443 175.500",
    "C193.895 190.478 184.375 213.708 185.375 214.708",
    "C185.621 214.954 187.715 211.857 190.030 207.827",
    "C211.190 170.984 229.863 146.093 255.968 119.933",
    "C274.854 101.008 282.998 94.207 302.034 81.466",
    "C334.671 59.621 367.531 47.376 401.250 44.492",
    "L409.000 43.829 408.984 47.165",
    "C408.958 52.704 405.255 68.515 401.010 81.213",
    "C382.392 136.898 338.799 184.709 277.000 217.224",
    "C271.225 220.263 263.913 223.788 260.750 225.058",
    "C254.629 227.517 254.126 228.307 256.511 231.712",
    "C258.282 234.241 258.484 234.089 249.500 237.002",
    "C226.868 244.341 200.420 256.771 183.918 267.825",
    "C173.918 274.522 156.961 289.225 158.000 290.296",
    "C158.275 290.579 163.450 287.694 169.500 283.883",
    "C175.550 280.073 186.125 274.083 193.000 270.573",
    "C264.905 233.856 345.414 226.155 422.387 248.633",
    "C434.634 252.210 468.194 264.823 465.830 264.961",
    "C465.461 264.982 459.741 263.440 453.118 261.534",
    "C422.666 252.769 376.068 246.967 347.500 248.384",
    "C320.590 249.719 284.052 255.527 283.798 258.510",
    "C283.694 259.727 291.796 264.541 298.477 267.231",
    "C306.163 270.326 319.360 270.612 338.812 268.103",
    "C385.602 262.070 433.627 269.250 469.963 287.712",
    "C475.721 290.638 480.874 293.474 481.416 294.016",
    "C482.061 294.661 476.225 295.004 464.450 295.010",
    "C407.520 295.043 349.853 308.084 300.500 332.086",
    "C290.412 336.992 272.833 346.834 271.147 348.519",
    "C269.278 350.389 273.301 349.263 283.966 344.933",
    "C302.548 337.389 332.479 327.629 351.000 323.074",
    "C386.266 314.400 413.893 311.393 450.000 312.298",
    "C474.559 312.914 491.602 315.535 509.306 321.421",
    "C520.784 325.236 519.954 325.640 504.924 323.552",
    "C419.615 311.701 330.506 332.225 238.000 385.033",
    "C224.991 392.460 221.855 394.386 200.762 407.913",
    "C184.591 418.282 178.817 420.978 172.750 420.990",
    "C167.060 421.002 164.441 418.869 163.413 413.387",
    "C160.912 400.055 178.394 366.762 202.136 339.644",
    "L206.387 334.788 197.443 335.644",
    "C183.073 337.019 158.519 336.519 150.152 334.681",
    "C132.833 330.876 120.785 321.947 117.439 310.437",
    "C112.326 292.850 123.492 270.717 146.912 252.015",
    "C154.528 245.934 155.702 244.562 156.798 240.464",
    "C158.983 232.296 168.599 206.900 174.208 194.482",
    "C184.044 172.710 197.989 150.083 213.332 131.000",
    "C229.597 110.770 255.612 87.415 277.277 73.590",
    "C286.990 67.393 310.855 55.436 323.062 50.653",
    "C335.623 45.730 360.750 38.583 358.864 40.470",
    "M375.000 209.596",
    "C430.712 216.655 477.541 237.609 509.241 269.661",
    "C514.049 274.523 518.765 279.625 519.721 281.000",
    "C521.404 283.419 521.347 283.408 517.980 280.669",
    "C500.484 266.434 486.556 257.516 468.000 248.668",
    "C452.323 241.193 438.766 236.261 424.000 232.663",
    "C395.297 225.667 374.955 223.024 349.705 223.010",
    "C333.212 223.000 332.865 222.956 330.455 220.545",
    "C329.105 219.195 328.000 217.046 328.000 215.768",
    "C328.000 212.845 330.558 209.125 333.357 207.978",
    "C336.189 206.817 360.536 207.763 375.000 209.596",
);

/// Wrap a dashboard HTML page with anti-framing and MIME-sniffing headers so
/// the local/hosted status UI (including the secret import modal) cannot be
/// embedded in a cross-origin iframe.
///
/// `no-store` because the page shows the node's state at one moment, and
/// `dashboard.js` takes loading it as proof that the node answered just now.
/// Without it, Back shows an old copy from the browser's cache and dates it to
/// the moment of going back.
fn dashboard_html_response(body: String) -> impl IntoResponse {
    (
        [
            (
                axum::http::header::X_FRAME_OPTIONS,
                axum::http::HeaderValue::from_static("DENY"),
            ),
            (
                axum::http::header::CONTENT_SECURITY_POLICY,
                axum::http::HeaderValue::from_static("frame-ancestors 'none'"),
            ),
            (
                axum::http::header::X_CONTENT_TYPE_OPTIONS,
                axum::http::HeaderValue::from_static("nosniff"),
            ),
            (
                axum::http::header::CACHE_CONTROL,
                axum::http::HeaderValue::from_static("no-store"),
            ),
        ],
        Html(body),
    )
}

/// Handler for `GET /` — returns a self-contained HTML dashboard.
///
/// The hosted-mode flag is read tolerantly: a composition without it is not a
/// hosted node, and the flag only decides whether the "Apps and permissions"
/// card is shown.
pub(super) async fn homepage(
    hosted_mode: Option<axum::Extension<crate::server::HostedMode>>,
) -> impl IntoResponse {
    let hosted = hosted_mode.is_some_and(|axum::Extension(h)| h.0);
    dashboard_html_response(homepage_html_for(network_status::get_snapshot(), hosted))
}

/// Handler for `GET /peer/{address}` — returns a detail page for a single peer.
pub(super) async fn peer_detail(Path(address): Path<String>) -> impl IntoResponse {
    dashboard_html_response(peer_detail_html(&address))
}

/// Handler for `GET /routing` — the network-wide routing model page.
pub(super) async fn routing() -> impl IntoResponse {
    dashboard_html_response(routing_html())
}

/// Per-contract detail page (#5369). Accepts either the full `ContractKey`
/// encoding or the `ContractInstanceId`, because the dashboard's own cards key
/// on different ones and an operator pasting either should land somewhere.
pub(super) async fn contract_detail(Path(key): Path<String>) -> impl IntoResponse {
    dashboard_html_response(contract_detail_html(&key))
}

/// Static files the dashboard pages reference: the self-hosted fonts and the
/// official rabbit logo. Served from the binary so the dashboard makes no
/// third-party request for its own chrome (the logo used to be hotlinked from
/// freenet.org, so an offline or firewalled node showed a broken image).
///
/// A fixed allowlist, matched exactly: the path segment is never used to touch
/// the filesystem. Cached for a day; the files only change with the binary.
pub(super) async fn dashboard_asset(Path(file): Path<String>) -> axum::response::Response {
    use axum::http::{StatusCode, header};
    let Some((content_type, body)) = dashboard_asset_bytes(&file) else {
        return StatusCode::NOT_FOUND.into_response();
    };
    (
        [
            (header::CONTENT_TYPE, content_type),
            (header::CACHE_CONTROL, "public, max-age=86400"),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        ],
        body,
    )
        .into_response()
}

fn dashboard_asset_bytes(file: &str) -> Option<(&'static str, &'static [u8])> {
    Some(match file {
        "inter-latin.woff2" => (
            "font/woff2",
            include_bytes!("home_page/assets/static/inter-latin.woff2").as_slice(),
        ),
        "ibm-plex-mono-400-latin.woff2" => (
            "font/woff2",
            include_bytes!("home_page/assets/static/ibm-plex-mono-400-latin.woff2").as_slice(),
        ),
        "ibm-plex-mono-600-latin.woff2" => (
            "font/woff2",
            include_bytes!("home_page/assets/static/ibm-plex-mono-600-latin.woff2").as_slice(),
        ),
        "freenet-logo.svg" => (
            "image/svg+xml",
            include_bytes!("home_page/assets/static/freenet-logo.svg").as_slice(),
        ),
        _ => return None,
    })
}

#[cfg(test)]
fn homepage_html() -> String {
    homepage_html_for(network_status::get_snapshot(), false)
}

/// Compact connection/health notice shown at the top of the default Apps tab
/// only when the node needs attention (starting up, connecting, degraded,
/// compile-isolation warning, or trouble). Returns an empty string when the
/// node is healthy so the default view stays focused on apps.
fn apps_status_notice(snap: &Option<network_status::NetworkStatusSnapshot>) -> String {
    let trouble_help;
    let (class, icon, text) = match snap {
        None => ("health-connecting", "&#x231B;", "Starting up..."),
        Some(s) => match s.health {
            network_status::HealthLevel::Healthy => {
                if s.compile_isolation_degraded && s.compile_isolation_explicit {
                    (
                        "health-degraded",
                        "&#x26A0;",
                        "Compile isolation is requested but not running on this node",
                    )
                } else if s.compile_isolation_refusing_for_memory {
                    (
                        "health-degraded",
                        "&#x26A0;",
                        "Node is short of memory under its service limit",
                    )
                } else {
                    return String::new();
                }
            }
            network_status::HealthLevel::Connecting => (
                "health-connecting",
                "&#x231B;",
                "Connecting to the network...",
            ),
            network_status::HealthLevel::Degraded => {
                let detail = if s.gateway_only_persisting {
                    "Only connected to gateways: no peer-to-peer connections yet"
                } else {
                    "Connected, but NAT traversal is failing"
                };
                ("health-degraded", "&#x26A0;", detail)
            }
            network_status::HealthLevel::Trouble => {
                trouble_help = cards::trouble_help_html(s);
                ("health-trouble", "&#x2716;", trouble_help.as_str())
            }
        },
    };
    format!(
        r##"<div class="health-banner {class} dash-status-notice" id="dash-status-notice"><div class="dash-status-body"><span class="health-icon" aria-hidden="true">{icon}</span><div>{text}</div></div><a class="dash-status-link" href="#diagnostics">View diagnostics</a></div>"##
    )
}

/// The "Apps and permissions" card. Empty on a hosted node, which does not
/// serve `/permission/apps`.
fn apps_card(hosted: bool) -> &'static str {
    if hosted {
        ""
    } else {
        r#"<div class="card">
            <h2>Apps and permissions</h2>
            <p class="note">Permissions you have given apps, such as running in the background. <a href="/permission/apps">Review or revoke</a>.</p>
        </div>"#
    }
}

/// The Diagnostics tab: links that jump to each card, then the cards.
///
/// Takes `(id, link text, card html)`. A card that renders nothing (an empty
/// string) gets neither a section nor a link, so a link never points at a card
/// that is not on the page. Ids start with `diag-`, which is how `dashboard.js`
/// knows that a URL ending in one of them belongs to the Diagnostics tab.
fn diagnostics_sections(sections: &[(&str, &str, String)]) -> String {
    let mut links = String::new();
    let mut cards = String::new();
    for (id, label, card) in sections {
        if card.is_empty() {
            continue;
        }
        // Infallible: writing to a String cannot fail.
        write!(links, r##"<li><a href="#{id}">{label}</a></li>"##).unwrap();
        // Infallible: writing to a String cannot fail.
        write!(
            cards,
            r#"<section class="diag-section" id="{id}">{card}</section>"#
        )
        .unwrap();
    }
    format!(
        r#"<nav class="diag-jump" aria-label="Diagnostics sections"><ul>{links}</ul></nav>{cards}"#
    )
}

/// Renders the homepage from an explicit snapshot rather than reading the
/// process-global `network_status` state directly. Split out so tests can
/// pass a known snapshot (including `None`) instead of relying on nothing
/// else in the same `cargo test` process having touched the global — see
/// #5732. `network_status::init` overwrites its `OnceLock`'s contents in
/// place on every call (it does not leak state from one initializer to the
/// next), but it does stamp a fresh `started_at`, and `get_snapshot()`'s
/// health computation treats `open_connections == 0 && elapsed_secs > 60`
/// as `Trouble`. So if some other test (e.g. in `operations::connect` or
/// `ring::connection_manager`) calls `network_status::init` and then more
/// than 60 real seconds pass before a test reads `homepage_html()`'s global
/// snapshot, the rendered title silently changes — an order/timing
/// dependency `homepage_html()`'s old single-source-of-truth read could not
/// be isolated from.
fn homepage_html_for(snap: Option<network_status::NetworkStatusSnapshot>, hosted: bool) -> String {
    let (version, uptime) = match &snap {
        Some(s) => (s.version.as_str(), format_duration(s.elapsed_secs)),
        None => ("?", "0s".to_string()),
    };

    let favicon = build_favicon_data_uri(&snap);
    let title = build_dashboard_title(&snap);

    let diagnostics = diagnostics_sections(&[
        ("diag-status", "Status", build_status_card(&snap)),
        ("diag-peers", "Peers", build_peers_card(&snap)),
        (
            "diag-transfer",
            "Data transfer",
            cards::build_transfer_card_for(&snap, hosted),
        ),
        (
            "diag-telemetry",
            "Telemetry",
            cards::build_telemetry_card_for(&snap, hosted),
        ),
        ("diag-hosting", "Hosting", build_hosting_card(&snap)),
        ("diag-bans", "Ban list", build_ban_list_card(&snap)),
        (
            "diag-subscriptions",
            "Subscriptions",
            build_contracts_card(&snap),
        ),
        ("diag-operations", "Operations", build_ops_card(&snap)),
        ("diag-counters", "More counters", build_counters_card(&snap)),
    ]);
    let telemetry_prompt = cards::build_telemetry_prompt_for(&snap, hosted);

    let peer_id = snap
        .as_ref()
        .and_then(|s| {
            if s.ring_stats.peer_id.is_empty() {
                None
            } else {
                Some(s.ring_stats.peer_id.as_str())
            }
        })
        .unwrap_or("?");
    let pub_key = snap
        .as_ref()
        .and_then(|s| {
            if s.ring_stats.own_pub_key.is_empty() {
                None
            } else {
                Some(s.ring_stats.own_pub_key.as_str())
            }
        })
        .unwrap_or("?");
    let peer_copy_btn = if peer_id == "?" {
        String::new()
    } else {
        r#"<button class="copy-btn" onclick="copyToClipboard(document.getElementById('peer-id').textContent).then(function(){showToast('Peer ID copied')})" title="Copy peer ID">&#x2398;</button>"#
            .to_string()
    };
    let pub_copy_btn = if pub_key == "?" {
        String::new()
    } else {
        r#"<button class="copy-btn" onclick="copyToClipboard(document.getElementById('pub-key').textContent).then(function(){showToast('Pub key copied')})" title="Copy public key">&#x2398;</button>"#
            .to_string()
    };

    format!(
        include_str!("home_page/assets/home.html"),
        CSS = CSS,
        JS = JS,
        favicon = favicon,
        title = html_escape(&title),
        version = html_escape(version),
        // Asset version = the build that compiled THIS served page. Baked in at
        // compile time so the JS can compare it against the live runtime version
        // fetched from /v1/version and warn when a cached page is stale (#4289).
        asset_version = html_escape(crate::config::PCK_VERSION),
        uptime = uptime,
        peer_id = html_escape(peer_id),
        peer_copy_btn = peer_copy_btn,
        pub_key = html_escape(pub_key),
        pub_copy_btn = pub_copy_btn,
        diagnostics = diagnostics,
        apps_status_notice = apps_status_notice(&snap),
        telemetry_prompt = telemetry_prompt,
        app_list = known_apps::app_list_html(),
        apps_card = apps_card(hosted),
    )
}

#[cfg(test)]
mod diagnostics_tab_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// Drive the real failure path (transport error text -> classifier ->
    /// recorded failure -> snapshot -> status card) and return the card.
    fn status_card_after_refusal(
        error: crate::transport::TransportError,
        version: &str,
        port: u16,
    ) -> String {
        use crate::node::network_status as ns;
        let message = error.to_string();
        ns::init(port, Default::default(), version.to_string());
        ns::record_gateway_failure(
            "10.9.8.7:31337".parse().unwrap(),
            ns::classify_transport_error(&message),
        );
        cards::build_status_card(&ns::get_snapshot())
    }

    /// Regression: an older peer refusing us must never produce the "update
    /// required" banner or an install command for an older version.
    #[test]
    fn older_peer_refusal_never_shows_update_banner() {
        let _lock = crate::node::network_status::lock_global_state_for_test();
        let card = status_card_after_refusal(
            crate::transport::TransportError::PeerVersionOutdated {
                peer_version: "0.2.117".into(),
            },
            "0.2.164",
            31350,
        );
        assert!(!card.contains("Version mismatch"), "{card}");
        assert!(!card.contains("Version mismatch"), "{card}");
        assert!(!card.contains("--version 0.2.117"), "{card}");
    }

    /// The real mismatch Display text with the remote OLDER than us must not
    /// produce the banner either (second guard in the classifier).
    #[test]
    fn mismatch_text_with_older_remote_never_shows_update_banner() {
        let _lock = crate::node::network_status::lock_global_state_for_test();
        let card = status_card_after_refusal(
            crate::transport::TransportError::ProtocolVersionMismatch {
                expected: "0.2.117".into(),
                actual: "0.2.164".into(),
            },
            "0.2.164",
            31352,
        );
        assert!(!card.contains("Version mismatch"), "{card}");
        assert!(!card.contains("--version 0.2.117"), "{card}");
    }

    /// A newer peer requiring an update keeps the banner for a node that has
    /// no connections, and the version it offers is newer than the running one.
    #[test]
    fn newer_peer_requiring_update_shows_banner_without_connections() {
        let _lock = crate::node::network_status::lock_global_state_for_test();
        let card = status_card_after_refusal(
            crate::transport::TransportError::ProtocolVersionMismatch {
                expected: "0.2.170".into(),
                actual: "0.2.164".into(),
            },
            "0.2.164",
            31351,
        );
        assert!(card.contains("Version mismatch"), "{card}");
        assert!(card.contains("--version 0.2.170"), "{card}");
    }

    /// A hosted node does not serve `/permission/apps`, so its home page does
    /// not link to it; a node that is not hosted keeps the link.
    ///
    /// FALSIFY: make `homepage` ignore its hosted flag (pass `false`).
    #[tokio::test]
    async fn the_hosted_home_page_does_not_link_to_the_apps_page() {
        use axum::body::to_bytes;
        async fn body(hosted: Option<bool>) -> String {
            let resp = homepage(hosted.map(|h| axum::Extension(crate::server::HostedMode(h))))
                .await
                .into_response();
            String::from_utf8(to_bytes(resp.into_body(), 1 << 22).await.unwrap().to_vec()).unwrap()
        }
        assert!(!body(Some(true)).await.contains("/permission/apps"));
        assert!(body(Some(false)).await.contains("/permission/apps"));
        assert!(body(None).await.contains("/permission/apps"));
    }

    /// Verifies emitted homepage markup only: Apps tab and panel precede
    /// Diagnostics, diagnostic cards live inside the hidden Diagnostics panel,
    /// initial ARIA/roving-tabindex attributes are set, healthy nodes omit the
    /// status notice on Apps while trouble nodes surface a link to Diagnostics,
    /// and hosted mode omits Apps and permissions. Interactive tab switching,
    /// auto-refresh restoration, and layout are guarded by Playwright
    /// (`dashboard-tabs.spec.ts` and `dashboard-layout.spec.ts`).
    #[test]
    fn homepage_defaults_to_apps_tab_with_diagnostics_panel_hidden() {
        let make_healthy_snap = || {
            let mut snap = base_snapshot();
            snap.health = HealthLevel::Healthy;
            snap.open_connections = 1;
            snap.elapsed_secs = 60;
            snap
        };
        let html = homepage_html_for(Some(make_healthy_snap()), false);

        assert!(
            html.contains(r#"<div class="dash-nav" role="tablist""#),
            "tablist container must use a div rather than overriding <nav>"
        );
        let apps_tab = html
            .find(r#"id="dash-tab-apps""#)
            .expect("Apps tab button present");
        let diag_tab = html
            .find(r#"id="dash-tab-diagnostics""#)
            .expect("Diagnostics tab button present");
        assert!(apps_tab < diag_tab, "Apps tab must precede Diagnostics tab");

        let apps_tab_line = extract_element_line(&html, r#"id="dash-tab-apps""#);
        let diag_tab_line = extract_element_line(&html, r#"id="dash-tab-diagnostics""#);
        assert!(
            apps_tab_line.contains(r#"aria-selected="true""#)
                && apps_tab_line.contains(r#"tabindex="0""#)
                && apps_tab_line.contains(r#"aria-controls="dash-panel-apps""#),
            "Apps tab must start selected and focusable: {apps_tab_line}"
        );
        assert!(
            diag_tab_line.contains(r#"aria-selected="false""#)
                && diag_tab_line.contains(r#"tabindex="-1""#)
                && diag_tab_line.contains(r#"aria-controls="dash-panel-diagnostics""#),
            "Diagnostics tab must start unselected with roving tabindex -1: {diag_tab_line}"
        );

        let apps_panel = html
            .find(r#"id="dash-panel-apps""#)
            .expect("Apps panel present");
        let diag_panel = html
            .find(r#"id="dash-panel-diagnostics""#)
            .expect("Diagnostics panel present");
        assert!(
            apps_panel < diag_panel,
            "Apps panel must precede Diagnostics panel"
        );

        let apps_panel_line = extract_element_line(&html, r#"id="dash-panel-apps""#);
        let diag_panel_line = extract_element_line(&html, r#"id="dash-panel-diagnostics""#);
        assert!(
            !apps_panel_line.contains("hidden"),
            "Apps panel must not start hidden: {apps_panel_line}"
        );
        assert!(
            diag_panel_line.contains("hidden"),
            "Diagnostics panel must start hidden in initial HTML: {diag_panel_line}"
        );

        let apps_slice = &html[apps_panel..diag_panel];
        // Apps first: on a fresh install the import card (for users moving off
        // a hosted node) is not the first thing to act on.
        let apps_pos = apps_slice
            .find("Apps and permissions")
            .expect("apps card in the Apps panel");
        let import_pos = apps_slice
            .find("Import your data")
            .expect("import card in the Apps panel");
        assert!(
            apps_pos < import_pos,
            "the Apps and permissions card must come before Import your data"
        );
        let diag_slice = &html[diag_panel..];
        assert!(
            apps_slice.contains("<h2>Apps</h2>")
                && apps_slice.contains("River Chat")
                && apps_slice.contains("Import your data")
                && apps_slice.contains("import-open-btn")
                && apps_slice.contains("Apps and permissions"),
            "Apps, Import your data, and Apps and permissions must live inside the default Apps panel"
        );
        assert!(
            !apps_slice.contains(r#"id="dash-status-notice""#),
            "Healthy node must not show a status notice banner on the default Apps tab"
        );
        assert!(
            diag_slice.contains("Connection Status")
                && diag_slice.contains("Network Peers")
                && diag_slice.contains("Data Transfer")
                && diag_slice.contains("Subscribed Contracts")
                && diag_slice.contains("Operations")
                && diag_slice.contains(r#"href="/routing""#),
            "Diagnostics cards must live inside the Diagnostics panel"
        );
        assert!(
            !apps_slice.contains("Connection Status") && !apps_slice.contains("Network Peers"),
            "Diagnostics cards must not leak into the default Apps panel"
        );

        // Hosted mode keeps Apps first without Apps and permissions, and keeps Diagnostics hidden.
        let hosted_html = homepage_html_for(Some(make_healthy_snap()), true);
        let h_apps = hosted_html.find(r#"id="dash-panel-apps""#).unwrap();
        let h_diag = hosted_html.find(r#"id="dash-panel-diagnostics""#).unwrap();
        assert!(hosted_html[h_apps..h_diag].contains("<h2>Apps</h2>"));
        assert!(!hosted_html[h_apps..h_diag].contains("Apps and permissions"));
        assert!(
            extract_element_line(&hosted_html, r#"id="dash-panel-diagnostics""#).contains("hidden")
        );

        // Trouble state surfaces a compact notice on the Apps tab linking to #diagnostics.
        let mut trouble_snap = make_healthy_snap();
        trouble_snap.health = HealthLevel::Trouble;
        let trouble_html = homepage_html_for(Some(trouble_snap), false);
        let t_apps = trouble_html.find(r#"id="dash-panel-apps""#).unwrap();
        let t_diag = trouble_html.find(r#"id="dash-panel-diagnostics""#).unwrap();
        let t_apps_slice = &trouble_html[t_apps..t_diag];
        assert!(
            t_apps_slice.contains(r#"id="dash-status-notice""#)
                && t_apps_slice.contains("Unable to connect")
                && t_apps_slice.contains(r##"href="#diagnostics""##),
            "Trouble node must show a compact notice linking to #diagnostics on the Apps tab"
        );
    }

    #[test]
    fn apps_status_notice_covers_all_health_and_isolation_branches() {
        // None snapshot -> starting up.
        let none_html = apps_status_notice(&None);
        assert!(none_html.contains("health-connecting") && none_html.contains("Starting up..."));

        // Healthy with no alerts -> silent.
        let mut healthy = base_snapshot();
        healthy.health = HealthLevel::Healthy;
        assert!(apps_status_notice(&Some(healthy)).is_empty());

        // Boundary: compile_isolation_degraded true with explicit false must stay silent.
        let mut implicit_degraded = base_snapshot();
        implicit_degraded.health = HealthLevel::Healthy;
        implicit_degraded.compile_isolation_degraded = true;
        implicit_degraded.compile_isolation_explicit = false;
        assert!(apps_status_notice(&Some(implicit_degraded)).is_empty());

        // Healthy + explicit compile_isolation_degraded -> degraded warning.
        let mut explicit_degraded = base_snapshot();
        explicit_degraded.health = HealthLevel::Healthy;
        explicit_degraded.compile_isolation_degraded = true;
        explicit_degraded.compile_isolation_explicit = true;
        let explicit_html = apps_status_notice(&Some(explicit_degraded));
        assert!(
            explicit_html.contains("health-degraded")
                && explicit_html.contains("Compile isolation")
        );

        // Healthy + compile_isolation_refusing_for_memory -> degraded warning.
        let mut mem_refusing = base_snapshot();
        mem_refusing.health = HealthLevel::Healthy;
        mem_refusing.compile_isolation_refusing_for_memory = true;
        let mem_html = apps_status_notice(&Some(mem_refusing));
        assert!(mem_html.contains("health-degraded") && mem_html.contains("short of memory"));

        // Connecting -> connecting notice.
        let mut connecting = base_snapshot();
        connecting.health = HealthLevel::Connecting;
        let conn_html = apps_status_notice(&Some(connecting));
        assert!(
            conn_html.contains("health-connecting")
                && conn_html.contains("Connecting to the network...")
        );

        // Degraded (NAT traversal vs gateway-only).
        let mut degraded_nat = base_snapshot();
        degraded_nat.health = HealthLevel::Degraded;
        degraded_nat.gateway_only_persisting = false;
        let nat_html = apps_status_notice(&Some(degraded_nat));
        assert!(nat_html.contains("health-degraded") && nat_html.contains("NAT traversal"));

        let mut degraded_gw = base_snapshot();
        degraded_gw.health = HealthLevel::Degraded;
        degraded_gw.gateway_only_persisting = true;
        let gw_html = apps_status_notice(&Some(degraded_gw));
        assert!(
            gw_html.contains("health-degraded") && gw_html.contains("Only connected to gateways")
        );

        // Trouble without and with a version mismatch failure.
        let mut trouble_generic = base_snapshot();
        trouble_generic.health = HealthLevel::Trouble;
        let generic_html = apps_status_notice(&Some(trouble_generic));
        assert!(
            generic_html.contains("health-trouble") && generic_html.contains("Unable to connect")
        );

        let mut trouble_mismatch = base_snapshot();
        trouble_mismatch.health = HealthLevel::Trouble;
        trouble_mismatch
            .failures
            .push(crate::node::network_status::FailureSnapshot {
                address: "10.0.0.1:31337".parse().unwrap(),
                reason_html: "Version mismatch (peer expects 0.2.200)".to_string(),
            });
        let mismatch_html = apps_status_notice(&Some(trouble_mismatch));
        assert!(
            mismatch_html.contains("health-trouble")
                && mismatch_html
                    .contains("Version mismatch: this Freenet is older than the network needs")
        );
    }
    // Explicit imports from submodules (not re-exported from root).
    use super::assets::JS;
    use super::cards::{
        build_ban_list_card, build_contracts_card, build_ops_card, build_peers_card,
        build_ring_svg, build_status_card, build_transfer_card, format_bytes,
    };
    use super::contract_detail::contract_detail_html_from;
    use super::estimator::{
        ChartUnit, RegKind, build_accuracy_panel, build_estimator_chart,
        build_estimator_chart_or_placeholder, build_regression_chart, failure_chart_y_max,
    };
    use super::favicon::{build_dashboard_title, build_favicon_data_uri};
    use super::peer_detail::peer_detail_html;
    use crate::conformance::property::Severity;
    use crate::conformance::status::{
        CheckedContract, MergeCheckStatus, MergeCheckView, MergeFinding,
    };
    use crate::node::network_status::{
        FailureSnapshot, HealthLevel, NatStatsSnapshot, NetworkStatusSnapshot, OpStatsSnapshot,
        RingStatsSnapshot,
    };
    use crate::transport::metrics::TransportSnapshot;
    use std::net::SocketAddr;

    #[test]
    fn nat_failures_note_only_when_some_attempts_failed() {
        const NOTE: &str = "Failed attempts are normal";
        let html_for = |successes: u64, attempts: u64| {
            let mut snap = base_snapshot();
            snap.open_connections = 1;
            snap.nat_stats.attempts = attempts as _;
            snap.nat_stats.successes = successes as _;
            let snap = Some(snap);
            build_status_card(&snap) + &build_counters_card(&snap)
        };
        assert!(html_for(3, 10).contains(NOTE), "some failures: note shown");
        assert!(
            !html_for(10, 10).contains(NOTE),
            "no failures: the note would describe failures that did not happen"
        );
        let all_failed = html_for(0, 10);
        assert!(
            !all_failed.contains(NOTE),
            "all failed: the port-forward advice applies instead"
        );
        assert!(all_failed.contains("nat-advice"));
    }

    #[test]
    fn external_address_comes_with_the_ip_visibility_note() {
        let mut snap = base_snapshot();
        snap.external_address = Some("203.0.113.7:31337".parse().unwrap());
        let html = build_status_card(&Some(snap));
        assert!(html.contains("Peers you connect to can see your IP address"));
        assert!(html.contains("not an anonymity network"));
        let html = build_status_card(&Some(base_snapshot()));
        assert!(
            !html.contains("can see your IP address"),
            "the note belongs with the external address line"
        );
    }

    #[test]
    fn compile_isolation_banners_say_exactly_what_is_happening() {
        // Startup fail-open of a mode the operator chose: compiles run
        // unchecked, and the page warns.
        let mut snap = base_snapshot();
        snap.compile_isolation_degraded = true;
        snap.compile_isolation_explicit = true;
        let html = build_status_card(&Some(snap));
        assert!(html.contains("compiled without its CPU and memory limits"));
        assert!(!html.contains("short of memory"));

        // The same under the default mode: no banner (the gauge records it).
        let mut snap = base_snapshot();
        snap.compile_isolation_degraded = true;
        snap.compile_isolation_explicit = false;
        let html = build_status_card(&Some(snap));
        assert!(
            !html.contains("Compile isolation"),
            "a degraded default must not show as a warning"
        );

        // Runtime headroom shortage: isolation is on and compiles are refused.
        let mut snap = base_snapshot();
        snap.compile_isolation_refusing_for_memory = true;
        let html = build_status_card(&Some(snap));
        assert!(html.contains("short of memory under its service limit"));
        assert!(html.contains("refused for now"));
        assert!(
            !html.contains("without its CPU and memory limits"),
            "isolation is still on, so the page must not say compiles are unchecked"
        );

        // Neither state: no compile-isolation banner.
        let html = build_status_card(&Some(base_snapshot()));
        assert!(!html.contains("Compile isolation"));
    }

    pub(super) fn base_snapshot() -> NetworkStatusSnapshot {
        NetworkStatusSnapshot {
            failures: Vec::new(),
            connection_attempts: 0,
            open_connections: 0,
            elapsed_secs: 10,
            listening_port: 31337,
            version: "0.1.0".to_string(),
            own_location: None,
            external_address: None,
            peers: Vec::new(),
            contracts: Vec::new(),
            op_stats: OpStatsSnapshot::default(),
            nat_stats: NatStatsSnapshot::default(),
            gateway_only_persisting: false,
            needs_missing_ipv4: false,
            bytes_uploaded: 0,
            bytes_downloaded: 0,
            transfer_totals: Default::default(),
            bandwidth_control: Default::default(),
            telemetry_control: Default::default(),
            bandwidth_history: Vec::new(),
            health: HealthLevel::Connecting,
            ring_stats: RingStatsSnapshot::default(),
            fair_queue: Default::default(),
            transport_snapshot: TransportSnapshot::default(),
            transport_period_age: None,
            ban_list: Default::default(),
            hosting: Default::default(),
            compile_isolation_degraded: false,
            compile_isolation_explicit: false,
            compile_isolation_refusing_for_memory: false,
        }
    }

    // ── Asset/runtime version mismatch banner (#4289) ──────────────────────

    /// Reference specification of the "stale assets" banner rule, used to test
    /// the logic the homepage JS implements client-side.
    ///
    /// The actual mismatch detection runs in the browser (see
    /// `checkVersionMismatch` in [`JS`]): the served page bakes in its
    /// `asset_version` (the build that generated the HTML/JS the browser is
    /// running) and fetches the live `runtime_version` from `/v1/version` at page
    /// load. This Rust function is the canonical, unit-testable statement of when
    /// the banner should appear; the JS mirrors it exactly. Keeping it here (and
    /// tested) makes the rule's edge cases explicit and guards against the JS
    /// drifting from the intended behaviour. It lives in the test module (not as
    /// production code) because the production decision is made in JS, not in the
    /// server-side render.
    ///
    /// The mismatch is meaningful in the #3967 / #4289 scenario: a browser is
    /// still holding a cached homepage emitted by an old binary while a newer
    /// binary is now the process actually answering requests. In that case the
    /// asset version (frozen in the cached page) differs from the live runtime
    /// version, and the page is genuinely stale — the user should refresh.
    ///
    /// The banner is shown **only** when both versions are known and they
    /// differ. A missing/unknown version on either side (`""` or `"?"`, e.g. the
    /// node is mid-startup and `network_status` has no snapshot yet) is treated
    /// as "can't tell" and never triggers the banner, so the warning cannot fire
    /// spuriously during startup. The comparison is an exact string match: any
    /// difference in the published version string (including pre-release suffixes
    /// like `0.2.68-rc1`) is a real asset/runtime divergence worth surfacing.
    fn should_show_version_banner(asset_version: &str, runtime_version: &str) -> bool {
        if !version_is_known(asset_version) || !version_is_known(runtime_version) {
            return false;
        }
        asset_version != runtime_version
    }

    /// A version string is "known" when it is non-empty and not the `"?"`
    /// placeholder used by the homepage when no `network_status` snapshot exists.
    /// Reference for the JS `versionIsKnown`; see [`should_show_version_banner`].
    fn version_is_known(version: &str) -> bool {
        !version.is_empty() && version != "?"
    }

    #[test]
    fn version_banner_hidden_when_versions_match() {
        assert!(
            !should_show_version_banner("0.2.49", "0.2.49"),
            "identical asset and runtime versions must not show the banner"
        );
    }

    #[test]
    fn version_banner_shown_when_versions_differ() {
        assert!(
            should_show_version_banner("0.2.37", "0.2.49"),
            "a stale cached asset version vs a newer runtime must show the banner"
        );
        // Direction is irrelevant: any divergence is worth surfacing.
        assert!(
            should_show_version_banner("0.2.49", "0.2.37"),
            "asset newer than runtime is still a mismatch worth surfacing"
        );
    }

    #[test]
    fn version_banner_treats_prerelease_suffixes_as_distinct() {
        // Pre-release / build-metadata suffixes are part of the published
        // version string; an exact mismatch there is a real divergence.
        assert!(
            should_show_version_banner("0.2.68-rc1", "0.2.68"),
            "0.2.68-rc1 and 0.2.68 are different builds and must mismatch"
        );
        assert!(
            !should_show_version_banner("0.2.68-rc1", "0.2.68-rc1"),
            "identical pre-release strings must not show the banner"
        );
    }

    #[test]
    fn version_banner_hidden_when_either_version_unknown() {
        // Startup race: node has no snapshot yet, so the runtime version is
        // the "?" placeholder or empty. The banner must not fire spuriously.
        assert!(
            !should_show_version_banner("0.2.49", "?"),
            "unknown runtime version (?) must not trigger the banner"
        );
        assert!(
            !should_show_version_banner("0.2.49", ""),
            "empty runtime version must not trigger the banner"
        );
        assert!(
            !should_show_version_banner("?", "0.2.49"),
            "unknown asset version (?) must not trigger the banner"
        );
        assert!(
            !should_show_version_banner("", "0.2.49"),
            "empty asset version must not trigger the banner"
        );
        assert!(
            !should_show_version_banner("?", "?"),
            "both unknown must not trigger the banner"
        );
    }

    #[test]
    fn homepage_renders_version_mismatch_banner_slot() {
        let html = homepage_html();
        assert!(
            html.contains("id=\"version-mismatch-banner\""),
            "homepage must render a hidden banner slot the JS can reveal on mismatch"
        );
        assert!(
            html.contains("data-asset-version="),
            "banner slot must carry the compile-time asset version for the JS comparison"
        );
        // The slot must ship hidden so it never flashes before the live check.
        let slot = extract_element_line(&html, "id=\"version-mismatch-banner\"");
        assert!(
            slot.contains("hidden"),
            "version mismatch banner must be hidden by default, got: {slot}"
        );
    }

    #[test]
    fn js_contains_version_mismatch_check() {
        assert!(
            JS.contains("checkVersionMismatch"),
            "JS must include the asset/runtime version mismatch check"
        );
        assert!(
            JS.contains("/v1/version"),
            "JS must query the runtime version endpoint"
        );
        // The JS must mirror should_show_version_banner: skip unknown ('?'/'')
        // versions so the banner can't fire during startup.
        assert!(
            JS.contains("data-asset-version"),
            "JS must read the baked-in asset version from the banner slot"
        );
    }

    /// Pins the import-data UI wiring (#4592, file-upload path): the homepage
    /// must render the import card's open button plus the modal form (file +
    /// key inputs), and the modal must ship hidden. A source-scrape guard so a
    /// refactor that drops the wiring fails CI rather than silently shipping a
    /// dead "Import data file" button.
    #[test]
    fn homepage_renders_import_ui_wiring() {
        let html = homepage_html();
        assert!(
            html.contains("import-open-btn"),
            "homepage must render the import-data open button"
        );
        for id in [
            "id=\"import-modal\"",
            "id=\"import-file\"",
            "id=\"import-key\"",
            "id=\"import-submit\"",
        ] {
            assert!(
                html.contains(id),
                "homepage must render import modal element `{id}`"
            );
        }
        // The modal ships hidden so it never flashes before the user opens it.
        let modal = extract_element_line(&html, "id=\"import-modal\"");
        assert!(
            modal.contains("hidden"),
            "import modal must be hidden by default, got: {modal}"
        );
    }

    /// The served dashboard JS must POST the upload to `/v1/import` with the
    /// bundle-key header the endpoint requires — the load-bearing half of the
    /// export→import round-trip. Pinned so a JS refactor can't silently break
    /// it while leaving the button in place.
    #[test]
    fn js_contains_import_upload_wiring() {
        assert!(
            JS.contains("/v1/import"),
            "JS must POST the bundle to the /v1/import endpoint"
        );
        assert!(
            JS.contains("X-Freenet-Bundle-Key"),
            "JS must send the bundle decryption key in the X-Freenet-Bundle-Key header"
        );
        assert!(
            JS.contains("runImport") && JS.contains("openImportModal"),
            "JS must define the import submit + modal-open handlers"
        );
    }

    #[test]
    fn favicon_grey_when_no_snapshot() {
        let uri = build_favicon_data_uri(&None);
        assert!(uri.starts_with("data:image/svg+xml,"));
        assert!(uri.contains("%239e9e9e"), "expected grey color");
    }

    #[test]
    fn favicon_teal_when_connected() {
        let mut snap = base_snapshot();
        snap.open_connections = 3;
        let uri = build_favicon_data_uri(&Some(snap));
        assert!(uri.contains("%230abab5"), "expected teal color");
    }

    #[test]
    fn favicon_dark_red_when_nat_fails() {
        let mut snap = base_snapshot();
        snap.nat_stats.attempts = 5;
        snap.nat_stats.successes = 0;
        let uri = build_favicon_data_uri(&Some(snap));
        assert!(uri.contains("%238b0000"), "expected dark red color");
    }

    #[test]
    fn favicon_red_when_failures_present() {
        let mut snap = base_snapshot();
        snap.failures.push(FailureSnapshot {
            address: "1.2.3.4:1234".parse::<SocketAddr>().unwrap(),
            reason_html: "timeout".to_string(),
        });
        let uri = build_favicon_data_uri(&Some(snap));
        assert!(uri.contains("%23f44336"), "expected red color");
    }

    #[test]
    fn favicon_amber_when_connecting() {
        let snap = base_snapshot();
        let uri = build_favicon_data_uri(&Some(snap));
        assert!(uri.contains("%23fbbf24"), "expected amber color");
    }

    #[test]
    fn favicon_connected_overrides_failures() {
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.nat_stats.attempts = 5;
        snap.nat_stats.successes = 0;
        snap.failures.push(FailureSnapshot {
            address: "1.2.3.4:1234".parse().unwrap(),
            reason_html: "timeout".to_string(),
        });
        let uri = build_favicon_data_uri(&Some(snap));
        assert!(
            uri.contains("%230abab5"),
            "connected should override failure colors"
        );
    }

    #[test]
    fn favicon_amber_when_nat_partially_succeeds() {
        let mut snap = base_snapshot();
        snap.nat_stats.attempts = 10;
        snap.nat_stats.successes = 3;
        let uri = build_favicon_data_uri(&Some(snap));
        assert!(
            uri.contains("%23fbbf24"),
            "partial NAT success should show amber, not dark red"
        );
    }

    #[test]
    fn favicon_dark_red_over_red_when_both_present() {
        let mut snap = base_snapshot();
        snap.nat_stats.attempts = 5;
        snap.nat_stats.successes = 0;
        snap.failures.push(FailureSnapshot {
            address: "1.2.3.4:1234".parse().unwrap(),
            reason_html: "timeout".to_string(),
        });
        let uri = build_favicon_data_uri(&Some(snap));
        assert!(
            uri.contains("%238b0000"),
            "NAT failure should take priority over connection failures"
        );
    }

    #[test]
    fn favicon_embedded_in_homepage() {
        let html = homepage_html();
        assert!(
            html.contains(r#"rel="icon" type="image/svg+xml" href="data:image/svg+xml,"#),
            "homepage should contain favicon data URI"
        );
    }

    #[test]
    fn health_banner_shown_for_each_level() {
        // Healthy
        let mut snap = base_snapshot();
        snap.health = HealthLevel::Healthy;
        snap.open_connections = 3;
        let html = build_status_card(&Some(snap));
        assert!(html.contains("health-good"), "healthy banner missing");
        // Superseded by #5370: the banner no longer declares the node healthy.
        // Four live v0.2.128 peers showed "Node is healthy" while answering
        // between 1.3% and 89% of their GETs, because the four inputs behind
        // the verdict are all connectivity and none of them can see whether
        // the node serves reads. The banner now states the connection count,
        // which is a fact, and the measured GET rate carries the rest.
        assert!(
            html.contains("Connected to 3 peers"),
            "the healthy state must still state its connection count, got: {html}"
        );
        assert!(
            !html.contains("Node is healthy"),
            "the verdict must not come back, got: {html}"
        );

        // Degraded
        let mut snap = base_snapshot();
        snap.health = HealthLevel::Degraded;
        snap.gateway_only_persisting = true;
        snap.open_connections = 1;
        let html = build_status_card(&Some(snap));
        assert!(html.contains("health-degraded"), "degraded banner missing");

        // Connecting
        let snap = base_snapshot(); // default is Connecting
        let html = build_status_card(&Some(snap));
        assert!(
            html.contains("health-connecting"),
            "connecting banner missing"
        );

        // Trouble
        let mut snap = base_snapshot();
        snap.health = HealthLevel::Trouble;
        let html = build_status_card(&Some(snap));
        assert!(html.contains("health-trouble"), "trouble banner missing");
    }

    /// dashboard.js reopens only `main details[id]` after it swaps `<main>`,
    /// so a `<details>` without an id snaps shut on every refresh.
    pub(super) fn assert_every_details_has_an_id(html: &str) {
        // The embedded dashboard.js mentions `<details>` in a comment.
        let html = match (html.find("<script>"), html.rfind("</script>")) {
            (Some(start), Some(end)) => format!("{}{}", &html[..start], &html[end..]),
            _ => html.to_string(),
        };
        for (at, _) in html.match_indices("<details") {
            let tag = &html[at..at + html[at..].find('>').unwrap()];
            assert!(tag.contains(" id=\""), "{tag} has no id");
        }
    }

    #[test]
    fn failures_demoted_when_connected() {
        let mut snap = base_snapshot();
        snap.open_connections = 3;
        snap.health = HealthLevel::Healthy;
        snap.failures.push(FailureSnapshot {
            address: "1.2.3.4:1234".parse().unwrap(),
            reason_html: "NAT traversal failed".to_string(),
        });
        let snap = Some(snap);
        assert!(
            !build_status_card(&snap).contains("NAT traversal failed"),
            "ordinary failures do not belong in the first card"
        );
        let html = build_counters_card(&snap);
        // Should use <details> (collapsed) instead of prominent .diagnostics
        assert!(
            html.contains("diagnostics-muted"),
            "failures should be demoted when connected"
        );
        assert_every_details_has_an_id(&html);
        assert!(
            !html.contains(r#"class="diagnostics""#),
            "should not use prominent diagnostics style"
        );
        assert!(
            html.contains("(normal)"),
            "should indicate failures are normal"
        );
    }

    #[test]
    fn failures_prominent_when_gateway_only_or_nat_blocked() {
        // Both cards: the warning is in the first, routine failures are in
        // "More counters", and neither may contradict the other.
        let connection_cards = |snap: NetworkStatusSnapshot| {
            let snap = Some(snap);
            build_status_card(&snap) + &build_counters_card(&snap)
        };

        // Connected only to gateways with persisting firewall warning:
        // failures must be prominent diagnostics, NOT demoted with "(normal)".
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.health = HealthLevel::Degraded;
        snap.gateway_only_persisting = true;
        snap.failures.push(FailureSnapshot {
            address: "1.2.3.4:1234".parse().unwrap(),
            reason_html: "NAT traversal failed".to_string(),
        });
        let html = connection_cards(snap);
        assert!(
            html.contains(r#"class="diagnostics""#),
            "failures should be prominent when gateway_only_persisting is true"
        );
        assert!(
            !html.contains("diagnostics-muted"),
            "failures must not be demoted when gateway_only_persisting is true"
        );
        assert!(
            !html.contains("(normal)"),
            "must not label failures '(normal)' when gateway_only_persisting is true"
        );
        assert!(
            !html.contains(r#"class="attempts""#),
            "should not show misleading 0-attempts line when open_connections > 0"
        );

        // Connected to peers but all NAT hole-punching attempts failed
        // (looks_blocked): failures must also be prominent, NOT "(normal)".
        let mut snap = base_snapshot();
        snap.open_connections = 2;
        snap.health = HealthLevel::Degraded;
        snap.gateway_only_persisting = false;
        snap.nat_stats.attempts = 10;
        snap.nat_stats.successes = 0;
        snap.nat_stats.recent_attempts = 5;
        snap.nat_stats.recent_successes = 0;
        snap.failures.push(FailureSnapshot {
            address: "5.6.7.8:5678".parse().unwrap(),
            reason_html: "timeout".to_string(),
        });
        let html = connection_cards(snap);
        assert!(
            html.contains(r#"class="diagnostics""#),
            "failures should be prominent when NAT looks blocked"
        );
        assert!(
            !html.contains("diagnostics-muted"),
            "failures must not be demoted when NAT looks blocked"
        );
        assert!(
            !html.contains("(normal)"),
            "must not label failures '(normal)' when NAT looks blocked"
        );

        // Even before NAT attempts reach the looks_blocked threshold, a
        // persisting gateway-only warning must not contradict itself with
        // "Failed attempts are normal".
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.health = HealthLevel::Degraded;
        snap.gateway_only_persisting = true;
        snap.nat_stats.attempts = 2;
        snap.nat_stats.successes = 0;
        let html = connection_cards(snap);
        assert!(
            !html.contains("Failed attempts are normal"),
            "must not say 'Failed attempts are normal' while showing firewall warning"
        );

        // Even with some NAT successes (not looks_blocked), persisting
        // gateway-only warning must still suppress "Failed attempts are normal"
        // and keep failures prominent.
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.health = HealthLevel::Degraded;
        snap.gateway_only_persisting = true;
        snap.nat_stats.attempts = 4;
        snap.nat_stats.successes = 2;
        snap.failures.push(FailureSnapshot {
            address: "5.6.7.8:5678".parse().unwrap(),
            reason_html: "timeout".to_string(),
        });
        let html = connection_cards(snap);
        assert!(html.contains(r#"class="diagnostics""#));
        assert!(!html.contains("diagnostics-muted"));
        assert!(!html.contains("(normal)"));
        assert!(!html.contains("Failed attempts are normal"));

        // Positive control: a healthy connected node (not gateway-only, not
        // NAT-blocked) MUST still demote occasional failures with "(normal)"
        // and show "Failed attempts are normal".
        let mut snap = base_snapshot();
        snap.open_connections = 3;
        snap.health = HealthLevel::Healthy;
        snap.gateway_only_persisting = false;
        snap.nat_stats.attempts = 4;
        snap.nat_stats.successes = 2;
        snap.failures.push(FailureSnapshot {
            address: "5.6.7.8:5678".parse().unwrap(),
            reason_html: "timeout".to_string(),
        });
        let html = connection_cards(snap);
        assert!(
            html.contains(r#"class="diagnostics-muted""#),
            "healthy connected node should still demote routine failures"
        );
        assert!(
            html.contains("(normal)"),
            "healthy connected node should still mark routine failures '(normal)'"
        );
        assert!(
            html.contains("Failed attempts are normal"),
            "healthy connected node with partial NAT failures should still show reassurance"
        );

        // Disconnected node (open_connections == 0) with failures must keep the
        // attempts counter line inside the prominent diagnostics box.
        let mut snap = base_snapshot();
        snap.open_connections = 0;
        snap.connection_attempts = 5;
        snap.elapsed_secs = 12;
        snap.failures.push(FailureSnapshot {
            address: "5.6.7.8:5678".parse().unwrap(),
            reason_html: "timeout".to_string(),
        });
        let html = connection_cards(snap);
        assert!(html.contains(r#"class="diagnostics""#));
        assert!(
            html.contains("5 connection attempts have failed since this node started 12s ago"),
            "disconnected node must retain the failure summary line: {html}"
        );
    }

    /// Regression for #5538: `connection_attempts` is only ever incremented
    /// when an attempt fails, so the page must not present it as a count of
    /// attempts. A node that connected first time would read "0 attempts".
    #[test]
    fn status_card_presents_failed_connections_as_failures() {
        let mut snap = base_snapshot();
        snap.open_connections = 2;
        snap.connection_attempts = 7;
        let snap = Some(snap);
        // Connected: the count is in "More counters", not on a "Retrying..."
        // line in the first card.
        let html = build_status_card(&snap);
        assert!(!html.contains(r#"class="attempts""#), "{html}");
        let html = build_counters_card(&snap);
        assert!(!html.contains("Conn attempts"), "{html}");
        assert!(
            html.contains(r#"<dt>Failed connection attempts</dt><dd class="counter-value">7</dd>"#),
            "{html}"
        );

        // Disconnected, no failure details kept: the sentence stands alone.
        for (count, expected) in [
            (
                1,
                "1 connection attempt has failed since this node started 10s ago. Retrying...",
            ),
            (
                2,
                "2 connection attempts have failed since this node started 10s ago. Retrying...",
            ),
        ] {
            let mut snap = base_snapshot();
            snap.connection_attempts = count;
            let html = build_status_card(&Some(snap));
            assert!(html.contains(expected), "{html}");
            assert!(!html.contains("Attempted"), "{html}");
        }

        // Nothing has failed: no sentence at all.
        let html = build_status_card(&Some(base_snapshot()));
        assert!(!html.contains(r#"class="attempts""#), "{html}");
    }

    #[test]
    fn rate_limit_stats_hidden_when_no_traffic() {
        // A fresh node (no relayed UPDATEs yet) must not render the
        // UPDATE rate-limiter row — keeps the idle dashboard uncluttered.
        let snap = base_snapshot();
        assert_eq!(snap.ring_stats.updates_accepted, 0);
        let html = build_counters_card(&Some(snap));
        assert!(
            !html.contains("Over the rate limit"),
            "rate-limit row should be hidden when the limiter has seen no traffic"
        );
    }

    #[test]
    fn fair_queue_stats_hidden_when_queue_never_used() {
        // An idle node must not render the queue row — same
        // uncluttered-dashboard rule as the rate limiter above.
        let snap = base_snapshot();
        assert_eq!(snap.fair_queue.high_water, 0);
        let html = build_counters_card(&Some(snap));
        assert!(
            !html.contains("Waiting now"),
            "queue row should be hidden until the queue has been used"
        );
    }

    #[test]
    fn fair_queue_stats_rendered_after_backlog_even_once_drained() {
        // The #4912 case: a burst that has since drained. Instantaneous depth
        // is back to 0, so ONLY `high_water` reveals that the executor was
        // ever backed up — a polled dashboard would otherwise show nothing.
        let mut snap = base_snapshot();
        snap.fair_queue.depth_total = 0;
        snap.fair_queue.high_water = 4096;
        snap.fair_queue.rejected_global_capacity = 17;
        let html = build_counters_card(&Some(snap));
        assert!(
            html.contains("Most waiting at once"),
            "peak-depth label missing"
        );
        assert!(
            html.contains("4096</dd>"),
            "peak depth must be shown even though the queue has since drained"
        );
        assert!(
            html.contains("Refused, queue full") && html.contains("17</dd>"),
            "queue-full reject count missing"
        );
    }

    #[test]
    fn fair_queue_per_contract_rejects_are_not_reported_as_zero() {
        // One hot contract hits its own per-tier cap while the node is
        // nowhere near global capacity. The row renders because rejections
        // happened, so it must not then show "0" for them — a card that
        // appears *because* of an event and reports zero of it is worse than
        // not rendering at all.
        let mut snap = base_snapshot();
        snap.fair_queue.high_water = 100;
        snap.fair_queue.rejected_per_contract = 42;
        snap.fair_queue.rejected_global_capacity = 0;
        let html = build_counters_card(&Some(snap));
        assert!(
            html.contains("Refused, one contract too busy"),
            "per-contract rejections need their own label"
        );
        assert!(
            html.contains("42</dd>"),
            "per-contract reject count must be displayed, not silently dropped"
        );
    }

    #[test]
    fn rate_limit_stats_rendered_when_active() {
        // Once the limiter has dropped traffic, the operator must see the
        // accepted / rate-limited / capacity-dropped counts on the card.
        let mut snap = base_snapshot();
        snap.ring_stats.updates_accepted = 1234;
        snap.ring_stats.updates_rate_limited = 56;
        snap.ring_stats.updates_capacity_dropped = 7;
        let html = build_counters_card(&Some(snap));
        assert!(html.contains("Updates accepted"), "accepted label missing");
        assert!(html.contains("1234</dd>"), "accepted count missing");
        assert!(
            html.contains("Over the rate limit"),
            "rate-limited label missing"
        );
        assert!(html.contains("56</dd>"), "rate-limited count missing");
        assert!(
            html.contains("Dropped, table full"),
            "capacity-dropped label missing"
        );
        assert!(html.contains("7</dd>"), "capacity-dropped count missing");
    }

    #[test]
    fn rate_limit_stats_shown_when_only_accepted() {
        // Boundary: accepted>0 but zero drops should still render the row
        // (operators want to see the limiter is active and healthy).
        let mut snap = base_snapshot();
        snap.ring_stats.updates_accepted = 10;
        let html = build_counters_card(&Some(snap));
        assert!(
            html.contains("Updates accepted"),
            "row should render once any UPDATE has been accepted"
        );
    }

    #[test]
    fn rate_limit_stats_shown_when_only_rate_limited() {
        // Boundary: the row's most operator-critical trigger. Independently
        // exercises the SECOND term of the OR guard so a `||`->`&&` change,
        // a dropped term, or a field-name swap is caught. A node that has
        // ONLY ever rate-limited (accepted/capacity both zero) must still
        // surface the signal.
        let mut snap = base_snapshot();
        snap.ring_stats.updates_rate_limited = 1;
        let html = build_counters_card(&Some(snap));
        assert!(
            html.contains("Over the rate limit"),
            "row must render when the limiter has rate-limited traffic"
        );
        assert!(html.contains("1</dd>"), "rate-limited count missing");
    }

    #[test]
    fn rate_limit_stats_shown_when_only_capacity_dropped() {
        // Boundary: independently exercises the THIRD term of the OR guard
        // (capacity drops signal identity churn / admission pressure). A
        // node that has ONLY ever capacity-dropped must still surface it.
        let mut snap = base_snapshot();
        snap.ring_stats.updates_capacity_dropped = 1;
        let html = build_counters_card(&Some(snap));
        assert!(
            html.contains("Dropped, table full"),
            "row must render when the limiter has capacity-dropped traffic"
        );
        assert!(html.contains("1</dd>"), "capacity-dropped count missing");
    }

    #[test]
    fn failures_prominent_when_not_connected() {
        let mut snap = base_snapshot();
        snap.open_connections = 0;
        snap.health = HealthLevel::Connecting;
        snap.failures.push(FailureSnapshot {
            address: "1.2.3.4:1234".parse().unwrap(),
            reason_html: "timeout".to_string(),
        });
        let html = build_status_card(&Some(snap));
        assert!(
            html.contains(r#"class="diagnostics""#),
            "failures should be prominent when not connected"
        );
        assert!(!html.contains("diagnostics-muted"), "should not be demoted");
    }

    #[test]
    fn transfer_card_shows_bytes() {
        let mut snap = base_snapshot();
        snap.bytes_uploaded = 1024 * 1024 * 5; // 5 MB
        snap.open_connections = 1;
        let html = build_transfer_card(&Some(snap));
        assert!(html.contains("5.0 MB"), "should show formatted bytes");
        assert!(html.contains("Uploaded"), "should show upload label");
    }

    #[test]
    fn transfer_card_hidden_when_fresh_start() {
        let mut snap = base_snapshot();
        snap.elapsed_secs = 3; // first few seconds, no traffic yet
        let html = build_transfer_card(&Some(snap));
        assert!(
            html.is_empty(),
            "transfer card should be hidden in first 10s with no data"
        );
    }

    // Superseded: the 10s grace period replaced the unconditional
    // hide-on-zero-open-connections logic (#3507).
    #[ignore]
    #[test]
    fn transfer_card_hidden_when_no_data() {
        let mut snap = base_snapshot();
        snap.elapsed_secs = 100; // well past grace, still no data
        // Old behaviour: hidden. New behaviour: shown (tested above).
    }

    #[test]
    fn transfer_card_shown_after_grace_period() {
        let snap = base_snapshot(); // elapsed_secs=10, no traffic → still show
        let html = build_transfer_card(&Some(snap));
        assert!(
            !html.is_empty(),
            "transfer card should render after grace period even without data"
        );
    }

    /// Non-zero transport metrics must render RTT, cwnd, and
    /// transfer sub-sections — currently every test uses default zeros,
    /// which skips those branches entirely.
    #[test]
    fn transfer_card_renders_subsections_with_data() {
        let mut snap = base_snapshot();
        snap.bytes_uploaded = 5000;
        snap.open_connections = 1;
        snap.transport_snapshot.avg_rtt_us = 12500; // 12.5ms
        snap.transport_snapshot.min_rtt_us = 8000;
        snap.transport_snapshot.max_rtt_us = 45000;
        snap.transport_snapshot.avg_cwnd_bytes = Some(32768);
        snap.transport_snapshot.peak_cwnd_bytes = 98304;
        snap.transport_snapshot.min_cwnd_bytes = 11264;
        snap.transport_snapshot.slowdowns_triggered = 23;
        snap.transport_snapshot.transfers_completed = 847;
        snap.transport_snapshot.transfers_failed = 3;
        snap.transport_snapshot.avg_transfer_time_ms = 1200;
        let html = build_transfer_card(&Some(snap));
        assert!(html.contains("RTT"), "RTT row missing");
        assert!(html.contains("12.5ms"), "avg RTT missing");
        assert!(html.contains("8.0ms"), "min RTT missing");
        assert!(html.contains("45.0ms"), "max RTT missing");
        assert!(html.contains("cwnd"), "cwnd row missing");
        assert!(
            html.contains("32.0 KB / 11.0 KB"),
            "avg and min cwnd: {html}"
        );
        // Neither figure belongs to the period the card states (#4860): the
        // peak is a connection's all-time one, and the slowdown count repeats
        // each connection's running total once per upload.
        assert!(!html.contains("96.0 KB"), "{html}");
        assert!(!html.contains("slowdowns"), "{html}");
        assert!(html.contains("847"), "transfers completed missing");
        assert!(html.contains("3"), "transfers failed missing");
        assert!(
            html.contains("1.200s avg"),
            "a real average must still render when transfers completed"
        );
    }

    /// A snapshot with every transport row present.
    fn transfer_snapshot() -> NetworkStatusSnapshot {
        let mut snap = base_snapshot();
        snap.bytes_uploaded = 5000;
        snap.bytes_downloaded = 6000;
        snap.transport_snapshot.avg_rtt_us = 12500;
        snap.transport_snapshot.avg_cwnd_bytes = Some(32768);
        snap.transport_snapshot.transfers_completed = 847;
        snap.transport_snapshot.peak_throughput_bps = 2048;
        snap
    }

    const SINCE_START: &str = "Since this node started";
    const SINCE_RESET: &str = "Recorded in the last ";
    const PERIOD_ROWS: [&str; 4] = ["Fastest upload", "Uploads (", "RTT (", "cwnd ("];

    /// Regression for #4860: byte totals count from node start, while the
    /// other rows restart at every telemetry snapshot. Each group must sit
    /// under a heading naming its own period.
    #[test]
    fn transfer_card_separates_periods_when_telemetry_resets_counters() {
        let mut snap = transfer_snapshot();
        snap.transport_period_age = Some(std::time::Duration::from_millis(22_400));
        let html = build_transfer_card(&Some(snap));
        let pos = |needle: &str| {
            html.find(needle)
                .unwrap_or_else(|| panic!("{needle}: {html}"))
        };
        let (start, reset) = (pos(SINCE_START), pos(SINCE_RESET));
        for row in [">Uploaded<", ">Downloaded<"] {
            assert!(start < pos(row) && pos(row) < reset, "{row}: {html}");
        }
        for row in PERIOD_ROWS {
            assert!(reset < pos(row), "{row}: {html}");
        }
        // The peak used to sit inside the Uploaded row, whose period differs.
        assert!(!html.contains("(peak"), "{html}");
        assert!(html[pos("Fastest upload")..].contains("2.0 KB/s"), "{html}");
    }

    /// The stated period is rounded up, never down, also past one hour where
    /// `format_duration` drops the seconds.
    #[test]
    fn transfer_card_never_understates_the_period() {
        for (millis, shown) in [
            (0, "1s"),
            (22_400, "23s"),
            (3_598_500, "59m 59s"),
            (3_599_500, "1h"),
            (3_658_000, "1h 1m"),
            (86_459_000, "24h 1m"),
        ] {
            let mut snap = transfer_snapshot();
            snap.transport_period_age = Some(std::time::Duration::from_millis(millis));
            let html = build_transfer_card(&Some(snap));
            let expected = format!("Recorded in the last {shown}</h3>");
            assert!(html.contains(&expected), "{expected}: {html}");
        }
    }

    /// With telemetry off nothing resets the counters, so every row covers the
    /// same period and one heading covers them all.
    #[test]
    fn transfer_card_has_one_period_when_counters_were_never_reset() {
        let html = build_transfer_card(&Some(transfer_snapshot()));
        assert!(!html.contains(SINCE_RESET), "{html}");
        let start = html.find(SINCE_START).expect("period heading");
        for row in PERIOD_ROWS {
            assert!(start < html.find(row).expect(row), "{row}: {html}");
        }
    }

    /// Nothing recorded since the last reset: no heading over an empty group.
    #[test]
    fn transfer_card_omits_reset_heading_with_no_rows_under_it() {
        let mut snap = base_snapshot();
        snap.bytes_uploaded = 5000;
        snap.transport_period_age = Some(std::time::Duration::from_millis(22_400));
        let html = build_transfer_card(&Some(snap));
        assert!(html.contains(SINCE_START), "{html}");
        assert!(!html.contains(SINCE_RESET), "{html}");
    }

    /// An all-failures window must NOT render an average.
    ///
    /// `avg_transfer_time_ms` is a sentinel 0 when nothing completed
    /// (metrics.rs guards the division), so rendering it would claim a measured
    /// "0.000s avg" for transfers that produced no timing at all. The window is
    /// reachable only since #4827 gave `transfers_failed` a writer: before that
    /// the counter was structurally 0, so this row required >=1 completion and
    /// the average was always real. A 30s all-failures window is exactly the
    /// sick-node case #4827 exists to surface, so the first thing it renders
    /// must not be a fabricated timing.
    #[test]
    fn transfer_card_omits_avg_when_nothing_completed() {
        let mut snap = base_snapshot();
        snap.bytes_uploaded = 5000;
        snap.open_connections = 1;
        snap.transport_snapshot.transfers_completed = 0;
        snap.transport_snapshot.transfers_failed = 3;
        // The sentinel metrics.rs produces when transfers_completed == 0.
        snap.transport_snapshot.avg_transfer_time_ms = 0;
        let html = build_transfer_card(&Some(snap));

        assert!(
            html.contains("0 ok / 3 fail"),
            "the failure row must still render — surfacing it is the point of #4827"
        );
        assert!(
            !html.contains("avg)"),
            "must not present the sentinel 0 as a measured average; got: {html}"
        );
    }

    fn rate(age_secs: u64, up: f64, down: f64) -> crate::transport::bandwidth_history::RateSample {
        crate::transport::bandwidth_history::RateSample {
            age: std::time::Duration::from_secs(age_secs),
            up_bytes_per_sec: up,
            down_bytes_per_sec: down,
        }
    }

    /// Fewer than two samples cannot draw a line, so the card says it is
    /// measuring instead of showing an empty or one-point chart.
    #[test]
    fn transfer_card_says_measuring_until_two_samples() {
        for history in [vec![], vec![rate(0, 1e3, 2e3)]] {
            let mut snap = base_snapshot();
            snap.bandwidth_history = history;
            let html = build_transfer_card(&Some(snap));
            assert!(html.contains("Measuring transfer rates"), "{html}");
            assert!(!html.contains("bw-line-up"), "{html}");
        }
    }

    /// The chart draws both directions at both widths, labels the latest
    /// rates, and its tooltips report the sampled values.
    #[test]
    fn transfer_card_draws_bandwidth_chart() {
        let mut snap = base_snapshot();
        snap.bandwidth_history = vec![
            rate(2, 1_000.0, 250_000.0),
            rate(1, 3_000.0, 500_000.0),
            rate(0, 2_000.0, 125_000.0),
        ];
        let html = build_transfer_card(&Some(snap));
        assert_eq!(html.matches("class=\"bw-line-up\"").count(), 2, "{html}");
        assert_eq!(html.matches("class=\"bw-line-down\"").count(), 2, "{html}");
        assert!(html.contains("Upload <b>2 KB/s</b>"), "{html}");
        assert!(html.contains("Download <b>125 KB/s</b>"), "{html}");
        assert!(
            html.contains("<title>1 s ago: upload 3 KB/s, download 500 KB/s</title>"),
            "{html}"
        );
        assert!(!html.contains("NaN"), "{html}");
    }

    /// Newest sample at the right edge, the peak at the top, zero on the
    /// baseline, upload and download not swapped. Pinned on the desktop
    /// chart: width 600, plot from x=62 to x=590 and y=8 to y=128.
    #[test]
    fn bandwidth_chart_geometry() {
        let mut snap = base_snapshot();
        snap.bandwidth_history = vec![rate(1, 3_000.0, 0.0), rate(0, 1_500.0, 0.0)];
        let html = build_transfer_card(&Some(snap));
        assert!(
            html.contains(r#"<path d="M581.2,8.0 L590.0,68.0" class="bw-line-up"/>"#),
            "{html}"
        );
        assert!(
            html.contains(r#"<path d="M581.2,128.0 L590.0,128.0" class="bw-line-down"/>"#),
            "{html}"
        );
    }

    /// Tooltips exist once per sample, on the desktop chart only, and their
    /// hover columns stay inside the plot even with only two samples.
    #[test]
    fn bandwidth_chart_tooltips_are_desktop_only_and_inside_the_plot() {
        let mut snap = base_snapshot();
        snap.bandwidth_history = vec![
            rate(60, 1.0, 1.0),
            rate(59, 1.0, 1.0),
            rate(1, 1.0, 1.0),
            rate(0, 2.0, 2.0),
        ];
        let html = build_transfer_card(&Some(snap));
        assert_eq!(html.matches("<title>").count(), 4, "{html}");
        assert!(html.contains("<title>now: upload"), "{html}");
        let narrow = html
            .split(r#"<div class="w-narrow">"#)
            .nth(1)
            .expect("narrow chart");
        assert!(!narrow.contains("bw-hit"), "{narrow}");
        for rect in html.split("<rect ").skip(1) {
            let attr = |name: &str| -> f64 {
                let v = rect.split(&format!("{name}=\"")).nth(1).unwrap();
                v[..v.find('"').unwrap()].parse().unwrap()
            };
            let (x, w) = (attr("x"), attr("width"));
            // Attributes are printed to 0.1, so allow that much rounding.
            assert!(
                x >= 62.0 && x + w <= 590.0 + 0.1,
                "rect {x}+{w} outside plot"
            );
            // One sampling interval (528 / 60 = 8.8) or less.
            assert!(w <= 8.8 + 0.1, "rect {x}+{w} wider than one interval");
        }
        // The edge columns are trimmed to half an interval rather than
        // shifted inward over the neighbouring sample's point.
        let widths: Vec<&str> = html
            .split(r#"class="bw-hit""#)
            .map(|chunk| chunk.rsplit("width=\"").next().unwrap())
            .collect();
        assert!(widths[0].starts_with("4.4\""), "oldest column: {html}");
        assert!(widths[3].starts_with("4.4\""), "newest column: {html}");
    }

    /// A stalled sampler leaves an old newest sample; the headline says how
    /// old instead of presenting it as the current rate.
    #[test]
    fn bandwidth_headline_flags_stale_samples() {
        let card = |newest: u64| {
            let mut snap = base_snapshot();
            snap.bandwidth_history = vec![rate(newest + 1, 1.0, 1.0), rate(newest, 1.0, 1.0)];
            build_transfer_card(&Some(snap))
        };
        let fresh = card(3);
        assert!(!fresh.contains("bw-stale"), "{fresh}");
        assert!(card(4).contains("as of 4 s ago"));
        assert!(card(40).contains("as of 40 s ago"));
    }

    #[test]
    fn transfer_card_renders_live_bandwidth_presets_totals_and_hides_on_hosted() {
        let make_snap = |cap: Option<u64>| {
            let mut snap = base_snapshot();
            snap.bytes_uploaded = 5_000_000;
            snap.bytes_downloaded = 12_000_000;
            snap.transfer_totals = crate::transport::transfer_totals::TransferTotalsSnapshot {
                today_uploaded: 1_500_000,
                today_downloaded: 2_500_000,
                month_uploaded: 50_000_000,
                month_downloaded: 120_000_000,
            };
            snap.bandwidth_control = network_status::BandwidthControlSnapshot {
                upload_cap_bytes_per_sec: cap,
                recommended_min_bytes_per_sec: 416_000,
                configurable: true,
            };
            snap.bandwidth_history =
                vec![rate(2, 200_000.0, 100_000.0), rate(1, 240_000.0, 120_000.0)];
            snap
        };

        // Local node renders presets, active Mobile / Metered button, low-cap warning,
        // Today / This month rows, and cap reference line on the SVG chart.
        let local_html = cards::build_transfer_card_for(&Some(make_snap(Some(250_000))), false);
        assert!(local_html.contains("bw-presets"), "{local_html}");
        assert!(local_html.contains("Unlimited"));
        assert!(local_html.contains("Home"));
        assert!(local_html.contains("Shared / Slow"));
        assert!(local_html.contains("Mobile / Metered"));
        assert!(local_html.contains(r#"class="bw-preset bw-preset-active" data-bw-cap="250000""#));
        assert!(
            local_html.contains("bw-cap-warn"),
            "low cap warning should render"
        );
        assert!(local_html.contains("Today"));
        assert!(local_html.contains("This month"));
        assert!(
            local_html.contains("bw-line-cap"),
            "cap line should draw near traffic"
        );

        // Very high cap relative to quiet traffic omits the chart line (to avoid
        // flattening traffic) while keeping the legend badge.
        let high_html = cards::build_transfer_card_for(&Some(make_snap(Some(50_000_000))), false);
        assert!(
            !high_html.contains("bw-line-cap"),
            "high cap must not flatten chart"
        );
        assert!(
            high_html.contains("bw-swatch-cap"),
            "cap legend should still appear"
        );
        assert!(
            !high_html.contains("bw-cap-warn"),
            "no warning above recommended min"
        );

        // Hosted node hides the bandwidth control presets entirely.
        let hosted_html = cards::build_transfer_card_for(&Some(make_snap(Some(250_000))), true);
        assert!(
            !hosted_html.contains("bw-presets"),
            "hosted dashboard must not expose local upload limit controls"
        );

        // Default peer cap (1 MB/s) activates Home preset with no low-cap warning.
        let home_html = cards::build_transfer_card_for(
            &Some(make_snap(Some(
                crate::config::DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT as u64,
            ))),
            false,
        );
        assert!(
            home_html.contains(r#"class="bw-preset bw-preset-active" data-bw-cap="1000000""#),
            "default 1 MB/s cap must activate Home preset"
        );
        assert!(
            !home_html.contains("bw-cap-warn"),
            "default 1 MB/s cap must not trigger low-cap warning"
        );

        // Custom cap activates Custom button with formatted speed.
        let custom_html = cards::build_transfer_card_for(&Some(make_snap(Some(750_000))), false);
        assert!(custom_html.contains(
            r#"class="bw-preset bw-custom-open-btn bw-preset-active" data-bw-current="750000""#
        ));
        assert!(custom_html.contains("750 KB/s"));

        // Unlimited (None or defensive Some(0)) activates Unlimited and omits cap legend/line.
        for cap in [None, Some(0)] {
            let unl_html = cards::build_transfer_card_for(&Some(make_snap(cap)), false);
            assert!(
                unl_html.contains(r#"class="bw-preset bw-preset-active" data-bw-cap="0""#),
                "cap {cap:?} should activate Unlimited"
            );
            assert!(!unl_html.contains("bw-swatch-cap"));
            assert!(!unl_html.contains("bw-line-cap"));
        }
    }

    /// The y axis tops out at or above the largest rate in either direction,
    /// so no line is clipped; an idle node still gets a usable axis.
    #[test]
    fn bandwidth_rate_axis_covers_the_peak() {
        for peak in [
            0.0,
            1.0,
            999.0,
            1_000.0,
            1_001.0,
            7_300.0,
            2.5e6,
            9.99e8,
            f64::NAN,
        ] {
            let (top, step) = cards::rate_axis(peak);
            assert!(top.is_finite() && step > 0.0, "peak {peak}: {top} {step}");
            if peak.is_finite() {
                assert!(top >= peak, "peak {peak} clipped by axis top {top}");
            }
            let steps = top / step;
            assert!((1.0..=4.0).contains(&steps), "peak {peak}: {steps} steps");
        }
    }

    #[test]
    fn format_bytes_units() {
        assert_eq!(format_bytes(0), "0 B");
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(1024), "1.0 KB");
        assert_eq!(format_bytes(1536), "1.5 KB");
        assert_eq!(format_bytes(1024 * 1024), "1.0 MB");
        assert_eq!(format_bytes(1024 * 1024 * 1024), "1.0 GB");
        assert_eq!(format_bytes(1024 * 1024 * 1024 * 3 / 2), "1.5 GB");
    }

    #[test]
    fn external_links_open_in_new_tab() {
        // Verify all external links in the template have target="_blank"
        let html = homepage_html();
        for line in html.lines() {
            if line.contains("href=\"https://") {
                assert!(
                    line.contains("target=\"_blank\""),
                    "external link missing target=\"_blank\": {line}"
                );
                assert!(
                    line.contains("rel=\"noopener noreferrer\""),
                    "external link missing rel=\"noopener noreferrer\": {line}"
                );
            }
        }
    }

    #[test]
    fn no_meta_refresh_in_homepage() {
        let html = homepage_html();
        assert!(
            !html.contains("http-equiv=\"refresh\""),
            "meta refresh must not be present — JS partial update is used instead"
        );
    }

    // ── Tab title surfaces connection state + count (#3509) ────────────────

    #[test]
    fn title_shows_trying_to_connect_when_no_snapshot() {
        // Before the first `network_status` snapshot exists (node mid-startup)
        // the title must fall back to the "trying to connect" indicator, not
        // crash or render a stale placeholder.
        assert_eq!(build_dashboard_title(&None), "\u{26A1} Dashboard");
    }

    #[test]
    fn title_shows_connection_count_when_connected() {
        let mut snap = base_snapshot();
        snap.open_connections = 4;
        assert_eq!(
            build_dashboard_title(&Some(snap)),
            "Freenet: 4 peers",
            "connected state must show the open connection count"
        );
    }

    #[test]
    fn title_shows_connection_count_boundary_one() {
        // Boundary: exactly one connection uses the singular form.
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        assert_eq!(build_dashboard_title(&Some(snap)), "Freenet: 1 peer");
    }

    #[test]
    fn title_shows_trouble_icon_on_health_trouble() {
        let mut snap = base_snapshot();
        snap.health = HealthLevel::Trouble;
        snap.open_connections = 0;
        assert_eq!(
            build_dashboard_title(&Some(snap)),
            "\u{26A0} Dashboard",
            "HealthLevel::Trouble must surface the warning icon"
        );
    }

    #[test]
    fn title_shows_trouble_icon_on_nat_failure() {
        // Even without HealthLevel::Trouble, an all-failed NAT traversal
        // history is a major connectivity error worth the same icon (mirrors
        // the favicon's dark-red NAT-failure precedence).
        let mut snap = base_snapshot();
        snap.nat_stats.attempts = 5;
        snap.nat_stats.successes = 0;
        snap.open_connections = 0;
        assert_eq!(build_dashboard_title(&Some(snap)), "\u{26A0} Dashboard");
    }

    #[test]
    fn title_shows_warning_icon_on_connection_failures() {
        // Mirrors the favicon's red case (build_favicon_data_uri's
        // `!s.failures.is_empty()` branch): a node can accumulate gateway
        // connection failures (e.g. Timeout) within the first 60s while
        // health == Connecting and nat_stats.attempts == 0 — no NAT history
        // yet, so this must not fall through to the default "connecting"
        // icon. Previously the title omitted this branch entirely and
        // showed the ⚡ default here, disagreeing with the favicon's red
        // "connection issues" icon for the same snapshot.
        let mut snap = base_snapshot();
        snap.open_connections = 0;
        snap.failures.push(FailureSnapshot {
            address: "1.2.3.4:1234".parse().unwrap(),
            reason_html: "Timeout".to_string(),
        });
        assert_eq!(build_dashboard_title(&Some(snap)), "\u{26A0} Dashboard");
    }

    #[test]
    fn title_shows_connecting_icon_by_default() {
        // Default base_snapshot(): HealthLevel::Connecting, zero connections,
        // no NAT attempts yet — the "still trying" fallback.
        let snap = base_snapshot();
        assert_eq!(build_dashboard_title(&Some(snap)), "\u{26A1} Dashboard");
    }

    #[test]
    fn title_connected_overrides_trouble_and_nat_failure() {
        // Connection count takes top priority even if failures/NAT problems
        // are still present in the snapshot (mirrors the favicon: "connected
        // wins" over lingering failure signals from before the connection
        // was established).
        let mut snap = base_snapshot();
        snap.open_connections = 2;
        snap.health = HealthLevel::Trouble;
        snap.nat_stats.attempts = 5;
        snap.nat_stats.successes = 0;
        assert_eq!(build_dashboard_title(&Some(snap)), "Freenet: 2 peers");
    }

    #[test]
    fn title_connected_overrides_failures() {
        // Same "connected wins" precedence as
        // title_connected_overrides_trouble_and_nat_failure, but exercised
        // against a bare `failures` signal with no Trouble/NAT-failure
        // present — connected must still win (mirrors
        // favicon_connected_overrides_failures).
        let mut snap = base_snapshot();
        snap.open_connections = 3;
        snap.failures.push(FailureSnapshot {
            address: "1.2.3.4:1234".parse().unwrap(),
            reason_html: "Timeout".to_string(),
        });
        assert_eq!(build_dashboard_title(&Some(snap)), "Freenet: 3 peers");
    }

    #[test]
    fn homepage_renders_dynamic_title() {
        // The rendered page must carry the derived title, not a static
        // placeholder — the JS refresh path re-reads it from `doc.title`.
        //
        // Pass `None` explicitly rather than going through `homepage_html()`
        // (which reads the process-global `network_status` snapshot) — see
        // `homepage_html_for`'s doc comment for why that global made this
        // test order/timing-dependent (#5732).
        let html = homepage_html_for(None, false);
        assert!(
            html.contains("<title>\u{26A1} Dashboard</title>"),
            "with no snapshot, the homepage must render the 'trying to \
             connect' title, got: {html}"
        );
    }

    #[test]
    fn js_syncs_title_on_refresh() {
        // Source-scrape guard: the auto-refresh handler must copy the
        // fetched document's title onto the live page so a backgrounded tab
        // reflects the current connection state without a full reload.
        assert!(
            JS.contains("document.title = doc.title"),
            "JS auto-refresh must sync document.title from the refreshed page"
        );
    }

    #[test]
    fn subscribe_cell_shows_active_count() {
        use crate::node::network_status::ContractSnapshot;

        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.op_stats.subscribes = (250, 3);
        snap.contracts = vec![
            ContractSnapshot {
                key_short: "ABC1...".to_string(),
                key_full: "ABC123".to_string(),
                instance_id: "ABC123".to_string(),
                subscribed_secs: 100,
                last_updated_secs: Some(5),
                is_receiving_updates: true,
                in_use: true,
            },
            ContractSnapshot {
                key_short: "DEF4...".to_string(),
                key_full: "DEF456".to_string(),
                instance_id: "DEF456".to_string(),
                subscribed_secs: 50,
                last_updated_secs: None,
                is_receiving_updates: true,
                in_use: true,
            },
        ];
        let html = build_ops_card(&Some(snap));
        assert!(
            html.contains("2 active"),
            "should show active subscription count, got: {html}"
        );
        assert!(
            html.contains("253 ops"),
            "should show total ops as secondary info, got: {html}"
        );
        assert!(
            !html.contains("\u{2713} 250"),
            "should not show raw success/fail format for subscribes"
        );
    }

    #[test]
    fn subscribe_cell_zero_ops_shows_active_only() {
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.op_stats.gets = (1, 0); // need some ops so card renders
        let html = build_ops_card(&Some(snap));
        assert!(
            html.contains("0 active"),
            "should show 0 active when no subscriptions, got: {html}"
        );
        assert!(!html.contains("0 ops"), "should hide ops line when zero");
    }

    #[test]
    fn no_meta_refresh_in_peer_detail() {
        let html = peer_detail_html("127.0.0.1:31337");
        assert!(
            !html.contains("http-equiv=\"refresh\""),
            "meta refresh must not be present — JS partial update is used instead"
        );
    }

    #[test]
    fn js_contains_auto_refresh() {
        assert!(
            JS.contains("scheduleRefresh"),
            "JS constant must contain the auto-refresh scheduler"
        );
    }

    #[test]
    fn js_slows_refresh_when_tab_hidden() {
        // #3353: a hidden/backgrounded tab must back off to a much longer
        // refresh interval instead of polling every 5s while nobody is
        // watching. Pin both constants and the document.hidden branch.
        assert!(
            JS.contains("document.hidden"),
            "JS must branch the refresh interval on document.hidden"
        );
        assert!(
            JS.contains("HIDDEN_REFRESH_MS"),
            "JS must define a distinct, longer interval for hidden tabs"
        );
        assert!(
            JS.contains("60000"),
            "hidden-tab interval should be a much longer backoff (e.g. 60s)"
        );
    }

    #[test]
    fn js_refreshes_immediately_on_tab_visible() {
        // #3353: returning to a hidden tab must not wait out the stale
        // 60s hidden-tab timer — it should refresh right away so the user
        // sees current data as soon as they look at it.
        assert!(
            JS.contains("visibilitychange"),
            "JS must listen for visibilitychange to react to tab focus changes"
        );
        assert!(
            JS.contains("refreshDashboard()"),
            "JS must expose a refreshDashboard function callable outside the timer chain"
        );
    }

    #[test]
    fn js_auto_refresh_has_no_setinterval() {
        // Auto-refresh must keep using setTimeout chaining (so slow responses
        // don't overlap) even after adding the visibility-aware cadence —
        // setInterval would let a hung fetch pile up parallel requests.
        assert!(
            !JS.contains("setInterval("),
            "auto-refresh must not switch to setInterval; keep setTimeout chaining"
        );
    }

    #[test]
    fn js_guards_against_concurrent_refresh_chains() {
        // Rule-review finding on #4777's visibility-aware refresh: without
        // resetting refreshTimer once its setTimeout fires, a visibilitychange
        // racing an in-flight timer-triggered fetch would clearTimeout() an
        // already-fired id (a no-op) and fork a second concurrent
        // refreshDashboard().finally(scheduleRefresh) chain, breaking the
        // documented "one fetch at a time" invariant. Pin both the in-flight
        // guard flag and the refreshTimer = null reset.
        assert!(
            JS.contains("refreshInFlight"),
            "JS must track an in-flight guard flag so refreshDashboard() \
             is a no-op while a fetch is already running"
        );
        assert!(
            JS.contains("refreshTimer = null"),
            "JS must reset refreshTimer to null once its setTimeout fires, \
             so a later clearTimeout(refreshTimer) can't silently no-op \
             against an already-fired timer id"
        );
        // The BEHAVIORAL coverage for this state machine lives in
        // dashboard_refresh.test.mjs (run via `npm test` in
        // crates/core/src/server, wired into the lint-assets CI job), which
        // extracts createRefreshScheduler between these markers and drives it
        // under Node with fake timers. Pin the markers here so a Rust-side
        // refactor can't silently strip the extraction points that test
        // depends on.
        assert!(
            JS.contains("refresh-scheduler:BEGIN") && JS.contains("refresh-scheduler:END"),
            "JS must keep the refresh-scheduler:BEGIN/END markers — \
             dashboard_refresh.test.mjs extracts the scheduler between them"
        );
        assert!(
            JS.contains("function createRefreshScheduler("),
            "JS must keep the injectable createRefreshScheduler factory \
             that dashboard_refresh.test.mjs tests behaviorally"
        );
    }

    #[test]
    fn regression_chart_sparse_is_placeholder() {
        // Fewer than 2 valid (positive, finite) points -> placeholder.
        let svg = build_regression_chart("Response time", RegKind::Time, &[(0.5, 0.4)]);
        assert!(svg.contains("collecting data"));
        assert!(svg.contains("Response time"));
    }

    #[test]
    fn regression_chart_time_renders_scatter_and_metric() {
        // predicted ~= actual, sub-second range -> ms axis labels, low error.
        let pairs: Vec<(f64, f64)> = (1..=20)
            .map(|i| {
                let actual = i as f64 * 0.01; // 10ms..200ms
                (actual * 1.1, actual) // 10% over-prediction
            })
            .collect();
        let svg = build_regression_chart("Response time", RegKind::Time, &pairs);
        assert!(svg.contains("Response time"));
        assert!(
            svg.contains("typically within &#215;1.1 · last 20"),
            "the headline is the typical miss factor, as on the peer page: {svg}"
        );
        assert!(svg.contains("<circle"));
        assert!(
            svg.contains("ms"),
            "sub-second axis should be labelled in ms"
        );
    }

    #[test]
    fn regression_chart_speed_uses_byte_units() {
        let pairs: Vec<(f64, f64)> = (1..=20)
            .map(|i| {
                let actual = i as f64 * 100_000.0; // up to ~2 MB/s
                (actual, actual)
            })
            .collect();
        let svg = build_regression_chart("Transfer speed", RegKind::Speed, &pairs);
        assert!(svg.contains("Transfer speed"));
        assert!(
            svg.contains("KB/s") || svg.contains("MB/s"),
            "throughput axis should use byte-rate units"
        );
    }

    #[test]
    fn regression_chart_filters_nonpositive() {
        // Zero/negative/non-finite values can't be plotted on a log axis and are
        // dropped, leaving too few points -> placeholder.
        let pairs = vec![(0.0, 1.0), (-1.0, 2.0), (f64::NAN, 3.0), (5.0, 0.0)];
        let svg = build_regression_chart("Response time", RegKind::Time, &pairs);
        assert!(svg.contains("collecting data"));
    }

    #[test]
    fn regression_chart_all_equal_points_render_finite() {
        // Every point identical -> degenerate log range. Must pad the range and
        // produce finite coordinates (no NaN) rather than dividing by a zero span.
        let pairs = vec![(1000.0, 1000.0), (1000.0, 1000.0), (1000.0, 1000.0)];
        let svg = build_regression_chart("Transfer speed", RegKind::Speed, &pairs);
        assert!(svg.contains("<svg"));
        assert!(
            svg.contains("<circle"),
            "should plot the overlapping points"
        );
        assert!(!svg.contains("NaN"), "no NaN coordinates, got: {svg}");
        // Single-decade fallback must still produce axis labels.
        assert!(svg.contains("B/s"), "endpoint axis labels should render");
    }

    #[test]
    fn regression_chart_single_decade_labels_endpoints() {
        // All points within one decade (no power-of-ten boundary lands in the
        // padded range): the chart must fall back to labelling the axis endpoints
        // rather than rendering an unlabelled axis.
        let pairs: Vec<(f64, f64)> = (0..12)
            .map(|i| {
                let a = 0.16 + (i as f64) * 0.04; // 0.16..0.60 s, within one decade
                (a, a)
            })
            .collect();
        let svg = build_regression_chart("Response time", RegKind::Time, &pairs);
        assert!(svg.contains("<svg"));
        assert!(!svg.contains("NaN"), "no NaN coords, got: {svg}");
        assert!(
            svg.contains("ms"),
            "endpoint axis labels should render in the single-decade case, got: {svg}"
        );
    }

    #[test]
    fn accuracy_panel_empty_when_no_data() {
        assert_eq!(build_accuracy_panel(&[], &[]), String::new());
    }

    #[test]
    fn accuracy_panel_renders_both_timing_models() {
        let response: Vec<(f64, f64)> = (1..=20)
            .map(|i| (i as f64 * 0.01, i as f64 * 0.01))
            .collect();
        let svg = build_accuracy_panel(&response, &[]);
        assert!(svg.contains("Response time") && svg.contains("<circle"));
        // The transfer model has no data yet, so its placeholder still appears.
        assert!(svg.contains("Transfer speed") && svg.contains("collecting data"));
    }

    /// Regression: with no data the helper must still emit a titled
    /// placeholder so all three prediction-component slots
    /// (Failure Probability, Response Time, Transfer Rate) stay
    /// visible on the peer dashboard. The previous behaviour hid the
    /// chart entirely, which masked the driver data-collection
    /// regression that left response-time/transfer-rate estimators
    /// permanently empty (Failure-Probability-only dashboard).
    #[test]
    fn build_estimator_chart_or_placeholder_empty_renders_titled_placeholder() {
        let html = build_estimator_chart_or_placeholder(
            "Response Time (s)",
            ChartUnit::Seconds,
            560.0,
            &[],
            &[],
            (0.0, 0.0),
            "0",
            "auto",
            "No timed responses have been observed from this peer yet.",
        );
        assert!(
            html.contains("<h3>Response Time (s)</h3>"),
            "empty placeholder must still display the chart title so the user sees the slot is part of the model, got: {html}"
        );
        assert!(
            html.contains("No timed responses have been observed"),
            "empty placeholder must explain why no curve is shown, got: {html}"
        );
        assert!(
            !html.contains("<svg"),
            "empty placeholder must not render an SVG, got: {html}"
        );
    }

    #[test]
    fn estimator_chart_overlays_raw_scatter() {
        // A fit curve plus raw observations: the chart must draw the scatter dots
        // (circles) behind the isotonic curve so the spread is visible.
        let curve = vec![(0.0, 0.1), (0.25, 0.5), (0.5, 0.9)];
        let scatter = vec![(0.05, 0.0), (0.1, 1.0), (0.3, 0.0), (0.4, 1.0)];
        let html = build_estimator_chart_or_placeholder(
            "Failure Probability",
            ChartUnit::Probability,
            560.0,
            &curve,
            &scatter,
            (0.0, 0.5),
            "0.0",
            "1.0",
            "no data",
        );
        assert!(html.contains("<svg"), "should render an SVG, got: {html}");
        assert_eq!(
            html.matches("h0").count(),
            4,
            "each raw observation renders as a scatter dot, got: {html}"
        );
    }

    #[test]
    fn build_estimator_chart_or_placeholder_renders_chart_when_data_present() {
        let curve = vec![(0.0, 0.1), (0.25, 0.5), (0.5, 0.9)];
        let html = build_estimator_chart_or_placeholder(
            "Failure Probability",
            ChartUnit::Probability,
            560.0,
            &curve,
            &[],
            (0.0, 0.5),
            "0.0",
            "1.0",
            "should not see this",
        );
        assert!(html.contains("<svg"), "non-empty curve must render an SVG");
        assert!(
            !html.contains("should not see this"),
            "non-empty curve must not show the empty-message text"
        );
    }

    #[test]
    fn failure_chart_y_max_zooms_to_twice_right_edge() {
        // Monotonic, tiny failure curve: right edge is 0.04 → twice that is
        // 0.08, rounded up to 0.10 for round ticks, so the line sits below
        // mid-height instead of hugging y=0.
        let curve = vec![(0.0, 0.001), (0.25, 0.02), (0.5, 0.04)];
        let y_max = failure_chart_y_max(&curve);
        assert!((y_max - 0.10).abs() < 1e-9, "expected 0.10, got {y_max}");
        // Twice the right edge already on a round step stays put.
        let on_step = failure_chart_y_max(&[(0.0, 0.0), (0.5, 0.025)]);
        assert!(
            (on_step - 0.05).abs() < 1e-9,
            "expected 0.05, got {on_step}"
        );
    }

    #[test]
    fn failure_chart_y_max_falls_back_to_full_range_without_signal() {
        // No failures observed (all-zero curve) → keep the original 0..1 axis
        // rather than collapsing to a degenerate zero-height range.
        let curve = vec![(0.0, 0.0), (0.5, 0.0)];
        assert_eq!(failure_chart_y_max(&curve), 1.0);
        // An empty curve also falls back to the full range.
        assert_eq!(failure_chart_y_max(&[]), 1.0);
    }

    #[test]
    fn failure_chart_y_max_capped_at_one() {
        // A large right edge would give 2x > 1; a probability axis can't exceed 1.
        let curve = vec![(0.0, 0.2), (0.5, 0.7)];
        assert_eq!(failure_chart_y_max(&curve), 1.0);
    }

    #[test]
    fn estimator_chart_labels_x_axis_as_distance() {
        // The x-axis is always ring distance; it must carry a "Distance" title.
        let curve = vec![(0.0, 0.1), (0.25, 0.5), (0.5, 0.9)];
        let html = build_estimator_chart(
            "Failure Probability",
            ChartUnit::Probability,
            560.0,
            &curve,
            &[],
            (0.0, 0.5),
            "0.0",
            "1.0",
        );
        assert!(
            html.contains(
                ">ring distance between peer and contract (0 = same spot, 0.5 = opposite side)<"
            ),
            "estimator chart must label its x-axis as the peer page does, got: {html}"
        );
    }

    #[test]
    fn estimator_chart_small_range_y_labels_stay_distinct() {
        // Zoomed failure axis (0.0 .. 0.01): a fixed 2-decimal format collapsed
        // the middle and top ticks to "0.00"/"0.01". Adaptive decimals must keep
        // all three ticks readable and distinct.
        let curve = vec![(0.0, 0.0), (0.25, 0.003), (0.5, 0.005)];
        let html = build_estimator_chart(
            "Failure Probability",
            ChartUnit::Probability,
            560.0,
            &curve,
            &[],
            (0.0, 0.5),
            "0.0",
            "0.01",
        );
        assert!(
            html.contains(">0.50%<"),
            "middle y-tick must remain readable at a small range, got: {html}"
        );
        assert!(
            html.contains(">1.00%<"),
            "top y-tick must remain readable at a small range, got: {html}"
        );
    }

    #[test]
    fn estimator_failure_axis_ticks_land_on_round_percentages() {
        // Twice a right edge of 8.15% read as "0.0% / 8.2% / 16.3%".
        let curve = vec![(0.0, 0.01), (0.25, 0.04), (0.5, 0.0815)];
        let html = build_estimator_chart(
            "Failure Probability",
            ChartUnit::Probability,
            560.0,
            &curve,
            &[],
            (0.0, 0.5),
            "0",
            &failure_chart_y_max(&curve).to_string(),
        );
        for tick in [">0%<", ">10%<", ">20%<"] {
            assert!(html.contains(tick), "missing tick {tick}: {html}");
        }
    }

    #[test]
    fn estimator_chart_keeps_offscale_failure_dots_when_zoomed() {
        // With a zoomed failure axis (0.0 .. 0.08), raw failure outcomes at
        // y=1.0 are off-scale-high. They must still render (clamped to the top
        // edge) instead of vanishing, so failures stay visible on the
        // low-probability peers the zoom targets. The scatter is one path of
        // zero-length `h0` segments, one per dot; the curve has none.
        let curve = vec![(0.0, 0.001), (0.25, 0.02), (0.5, 0.04)];
        let scatter = vec![(0.1, 0.0), (0.2, 1.0), (0.3, 1.0)];
        let html = build_estimator_chart(
            "Failure Probability",
            ChartUnit::Probability,
            560.0,
            &curve,
            &scatter,
            (0.0, 0.5),
            "0.0",
            "0.08",
        );
        let dots = html.matches("h0").count();
        assert!(
            dots >= 3,
            "all 3 scatter dots (incl. the 2 off-scale failures) must render, got {dots}: {html}"
        );
    }

    fn sample_peer(addr: &str, location: f64) -> crate::node::network_status::PeerSnapshot {
        use crate::node::network_status::PeerSnapshot;
        PeerSnapshot {
            address: addr.parse().unwrap(),
            is_gateway: false,
            location: Some(location),
            connected_secs: 60,
            peer_key_location: None,
            bytes_sent: 1024,
            bytes_received: 2048,
        }
    }

    #[test]
    fn ring_svg_dots_link_to_peer_pages() {
        let peers = vec![sample_peer("127.0.0.1:31337", 0.25)];
        let svg = build_ring_svg(Some(0.5), &peers, &[]);
        assert!(
            svg.contains("<a href=\"/peer/127.0.0.1:31337\""),
            "ring peer dot must be wrapped in a link to /peer/{{addr}}, got: {svg}"
        );
        assert!(
            svg.contains("<title>"),
            "ring peer dot must include a <title> tooltip, got: {svg}"
        );
    }

    #[test]
    fn peers_table_is_sortable_with_raw_sort_values() {
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.peers = vec![sample_peer("127.0.0.1:31337", 0.25)];
        let html = build_peers_card(&Some(snap));
        assert!(
            html.contains("class=\"sortable\""),
            "peers table must be sortable"
        );
        assert!(
            html.contains("data-sort-type=\"num\""),
            "peers table must declare numeric sort columns"
        );
        // Bytes are formatted (e.g. "1.0 KB") but must sort by raw byte counts.
        assert!(
            html.contains("data-sort=\"1024\""),
            "sent bytes cell must carry raw byte count for sorting"
        );
        assert!(
            html.contains("data-sort=\"2048\""),
            "recv bytes cell must carry raw byte count for sorting"
        );
    }

    /// The network-wide routing page is reachable from the home dashboard,
    /// even on a node with no peers yet (the status card always renders once
    /// the node is up; the peers card does not).
    #[test]
    fn status_card_links_to_the_routing_page() {
        let html = build_status_card(&Some(base_snapshot()));
        assert!(html.contains(r#"href="/routing""#), "{html}");
    }

    /// A `<th>` cannot take keyboard focus, so sorting needs a button in it.
    /// What the button does is tested in `dashboard-keyboard.spec.ts`.
    #[test]
    fn every_sortable_column_header_holds_a_button() {
        use crate::node::network_status::{ContractSnapshot, HostedContractEntry};
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.peers = vec![sample_peer("127.0.0.1:31337", 0.25)];
        snap.contracts = vec![ContractSnapshot {
            key_short: "ABC1...".to_string(),
            key_full: "ABC123XYZ".to_string(),
            instance_id: "ABC123XYZ".to_string(),
            subscribed_secs: 100,
            last_updated_secs: Some(5),
            is_receiving_updates: true,
            in_use: true,
        }];
        snap.hosting.budget_bytes = 1024 * 1024;
        snap.hosting.contract_count = 1;
        snap.hosting.contracts = vec![HostedContractEntry {
            key_full: "ABC123XYZ".to_string(),
            key_short: "ABC1...".to_string(),
            size_bytes: 1024,
            read_count: 0,
            recency_seq: 0,
            eviction_eligible: true,
        }];
        let snap = Some(snap);
        for (html, columns) in [
            (build_peers_card(&snap), 6),
            (build_hosting_card(&snap), 4),
            (build_contracts_card(&snap), 4),
        ] {
            let (_, table) = html
                .split_once(r#"<table class="sortable""#)
                .expect("card has a sortable table");
            let (head, _) = table.split_once("</thead>").expect("table has a header");
            let headers: Vec<&str> = head.split("<th ").skip(1).collect();
            assert_eq!(headers.len(), columns, "{head}");
            for header in headers {
                assert!(
                    header.contains(r#"<button type="button" class="sort-btn">"#),
                    "column header without a sort button: {header}"
                );
            }
        }
    }

    #[test]
    fn contracts_table_has_copy_button() {
        use crate::node::network_status::ContractSnapshot;
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.contracts = vec![ContractSnapshot {
            key_short: "ABC1...".to_string(),
            key_full: "ABC123XYZ".to_string(),
            instance_id: "ABC123XYZ".to_string(),
            subscribed_secs: 100,
            last_updated_secs: Some(5),
            is_receiving_updates: true,
            in_use: true,
        }];
        let html = build_contracts_card(&Some(snap));
        assert!(
            html.contains("class=\"copy-key\""),
            "contract cell must render a copy button"
        );
        assert!(
            html.contains("data-copy=\"ABC123XYZ\""),
            "copy button must carry the full contract key, got: {html}"
        );
        assert!(
            html.contains("class=\"sortable\""),
            "contracts table must be sortable"
        );
    }

    #[test]
    fn header_includes_update_badge() {
        let html = homepage_html();
        assert!(
            html.contains("id=\"update-badge\""),
            "homepage header must expose an update-badge slot for the JS update check"
        );
        assert!(
            html.contains("id=\"version-badge\""),
            "homepage header must tag the version badge with an id so the JS check can read data-version"
        );
        assert!(
            html.contains("data-version="),
            "version badge must expose data-version for the update comparison"
        );
    }

    #[test]
    fn js_contains_update_check_and_sort() {
        // Lightweight contract: the dashboard JS must keep the new
        // helpers wired up. If you rename them, update both sides.
        assert!(
            JS.contains("checkForUpdate"),
            "JS must include the update check function"
        );
        assert!(
            JS.contains("applySort"),
            "JS must include the table sort function"
        );
        assert!(
            JS.contains("copyToClipboard"),
            "JS must include the clipboard copy helper"
        );
    }

    // ── Edge cases for the ring SVG ─────────────────────────────────────────

    #[test]
    fn ring_svg_self_dot_has_title_but_no_link() {
        // The local node has no /peer/{addr} page, so the self circle
        // must NOT be wrapped in an <a>, but it should still expose a
        // <title> for parity with the peer dots.
        let svg = build_ring_svg(Some(0.42), &[], &[]);
        assert!(svg.contains("<svg"), "ring SVG should still render");
        assert!(
            !svg.contains("<a "),
            "self-only ring must not contain any <a> wrappers, got: {svg}"
        );
        assert!(
            svg.contains("<g class=\"ring-self\">"),
            "self dot must be wrapped in a <g> with the ring-self class"
        );
        assert!(
            svg.contains("<title>You "),
            "self dot must include a 'You' title, got: {svg}"
        );
    }

    #[test]
    fn ring_svg_distinguishes_gateway_in_link_title() {
        // Gateway peers and regular peers route to the same /peer/{addr}
        // page, but the SVG <title> tooltip should label them differently
        // so users can identify gateways without hovering each one.
        use crate::node::network_status::PeerSnapshot;
        let gw = PeerSnapshot {
            address: "10.0.0.1:31337".parse().unwrap(),
            is_gateway: true,
            location: Some(0.10),
            connected_secs: 0,
            peer_key_location: None,
            bytes_sent: 0,
            bytes_received: 0,
        };
        let peer = sample_peer("10.0.0.2:31338", 0.90);
        let svg = build_ring_svg(Some(0.5), &[gw, peer], &[]);
        assert!(
            svg.contains("<title>Gateway 10.0.0.1:31337"),
            "gateway dot title must say 'Gateway', got: {svg}"
        );
        assert!(
            svg.contains("<title>Peer 10.0.0.2:31338"),
            "regular peer title must say 'Peer', got: {svg}"
        );
        assert!(
            svg.contains("href=\"/peer/10.0.0.1:31337\""),
            "gateway dot must still link to /peer/{{addr}}"
        );
    }

    #[test]
    fn ring_svg_omitted_when_no_locations() {
        // If neither own_location nor any peer has a location, there's
        // nothing to plot — return empty so the card just shows the table.
        use crate::node::network_status::PeerSnapshot;
        let no_loc_peer = PeerSnapshot {
            address: "10.0.0.3:1".parse().unwrap(),
            is_gateway: false,
            location: None,
            connected_secs: 0,
            peer_key_location: None,
            bytes_sent: 0,
            bytes_received: 0,
        };
        assert!(build_ring_svg(None, &[no_loc_peer], &[]).is_empty());
        assert!(build_ring_svg(None, &[], &[]).is_empty());
    }

    /// Pin: build_ring_svg renders hosted contracts as faint dots
    /// (`ring-hosted`) on the inner ring (non-flagged ones). Without this
    /// the inner ring was visually empty in healthy state and made
    /// the renderer look unfinished.
    ///
    /// Rule-review of #4298 caught that the new `hosted_contracts`
    /// rendering loop was untested — every test site passed `&[]`.
    /// This test exercises the happy path (at least one dot
    /// rendered) and the skip-flagged path (a contract present in
    /// BOTH hosted and flagged sets gets the flagged marker only,
    /// not a duplicate hosted dot).
    #[test]
    fn ring_svg_renders_hosted_contracts_on_inner_ring() {
        use crate::node::network_status::ContractSnapshot;

        let hosted = vec![
            ContractSnapshot {
                key_short: "HOST1...".to_string(),
                key_full: "HOST1_with_params".to_string(),
                instance_id: "HOST1".to_string(),
                subscribed_secs: 60,
                last_updated_secs: Some(5),
                is_receiving_updates: true,
                in_use: true,
            },
            ContractSnapshot {
                key_short: "HOST2...".to_string(),
                key_full: "HOST2_with_params".to_string(),
                instance_id: "HOST2".to_string(),
                subscribed_secs: 60,
                last_updated_secs: Some(5),
                is_receiving_updates: true,
                in_use: true,
            },
        ];

        let svg = build_ring_svg(Some(0.5), &[], &hosted);
        let hosted_dot_count = svg.matches("class=\"ring-hosted\"").count();
        assert_eq!(
            hosted_dot_count, 2,
            "expected exactly 2 hosted-contract dim dots (HOST1, HOST2), got {hosted_dot_count}"
        );
    }

    #[test]
    fn ring_svg_no_hosted_contracts_means_no_dim_dots() {
        let svg = build_ring_svg(Some(0.5), &[], &[]);
        assert!(
            !svg.contains("ring-hosted"),
            "empty hosted slice must produce no hosted-contract dots, got:\n{svg}"
        );
    }

    // ── Sort attribute coverage for both tables ─────────────────────────────

    #[test]
    fn peers_table_handles_missing_location_in_sort() {
        // A peer with no known location should still be sortable: emit
        // an empty data-sort so the JS comparator treats it as the
        // largest value (sinks to the bottom in ascending order).
        use crate::node::network_status::PeerSnapshot;
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.peers = vec![PeerSnapshot {
            address: "10.0.0.4:1".parse().unwrap(),
            is_gateway: false,
            location: None,
            connected_secs: 5,
            peer_key_location: None,
            bytes_sent: 0,
            bytes_received: 0,
        }];
        let html = build_peers_card(&Some(snap));
        assert!(
            html.contains("data-sort=\"\">-<"),
            "peer row with unknown location must emit empty data-sort, got: {html}"
        );
    }

    #[test]
    fn contracts_table_preserves_full_key_tooltip_and_code_markup() {
        // The full-key tooltip on the cell predates the copy button and
        // must NOT be lost when we add the button — that tooltip is
        // still useful for hover-only users (e.g. read-only screenshots).
        // Likewise, <code>{short}</code> must stay outside the button so
        // the abbreviated key keeps its monospace styling.
        //
        // Amended for #5369: the <code> is now wrapped in an <a> to the
        // per-contract detail page, so it no longer DIRECTLY precedes the
        // button. That is a deliberate reversal of one clause of the
        // original intent, which asked for no hover state on the contract
        // text — written when there was nowhere for the key to link TO.
        // Now there is, and a link on the key is how the page is reached.
        // What still holds, and is what these assertions protect, is that
        // <code> stays OUTSIDE the copy button: nesting it would make the
        // key text a click target for "copy" rather than for "open", and
        // would put the monospace styling inside a button's hover state.
        use crate::node::network_status::ContractSnapshot;
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.contracts = vec![ContractSnapshot {
            key_short: "DEAD...".to_string(),
            key_full: "DEADBEEF".to_string(),
            instance_id: "DEADBEEF".to_string(),
            subscribed_secs: 60,
            last_updated_secs: Some(2),
            is_receiving_updates: true,
            in_use: true,
        }];
        let html = build_contracts_card(&Some(snap));
        assert!(
            html.contains("title=\"DEADBEEF\""),
            "the original full-key cell tooltip must be preserved, got: {html}"
        );
        assert!(
            html.contains("<code>DEAD...</code>"),
            "the abbreviated key must stay as a plain <code> sibling of the button, got: {html}"
        );
        // Lock in the markup: the <code> element is a sibling of the
        // button, NOT wrapped inside it.
        assert!(
            !html.contains("class=\"copy-key\" data-copy=\"DEADBEEF\" title=\"Copy contract key\" aria-label=\"Copy contract key\">⧉</button><code>"),
            "<code> must come BEFORE the copy button"
        );
        assert!(
            html.contains("</code></a><button type=\"button\" class=\"copy-key\""),
            "<code> must sit inside the detail link and directly precede the \
             copy button, got: {html}"
        );
        // The link must target the detail page with the FULL key, not the
        // abbreviation — the abbreviation is ambiguous and the page looks up
        // by full key or instance id.
        assert!(
            html.contains("href=\"/contract/DEADBEEF\""),
            "the key must link to its detail page by full key, got: {html}"
        );
    }

    #[test]
    fn contracts_table_never_updated_sorts_last() {
        // Contracts that have never been updated (last_updated_secs = None)
        // should sink to the bottom in ascending order — represented as
        // u64::MAX in the data-sort attribute. If we emitted "-" or 0,
        // the row would jump to the top and look "freshest".
        use crate::node::network_status::ContractSnapshot;
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.contracts = vec![
            ContractSnapshot {
                key_short: "FRESH..".to_string(),
                key_full: "FRESH".to_string(),
                instance_id: "FRESH".to_string(),
                subscribed_secs: 1,
                last_updated_secs: Some(1),
                is_receiving_updates: true,
                in_use: true,
            },
            ContractSnapshot {
                key_short: "NEVER..".to_string(),
                key_full: "NEVER".to_string(),
                instance_id: "NEVER".to_string(),
                subscribed_secs: 1,
                last_updated_secs: None,
                is_receiving_updates: true,
                in_use: true,
            },
        ];
        let html = build_contracts_card(&Some(snap));
        let sentinel = format!("data-sort=\"{}\">-<", u64::MAX);
        assert!(
            html.contains(&sentinel),
            "never-updated contract must emit data-sort=\"{}\" so it sorts last in ascending order, got: {html}",
            u64::MAX
        );
    }

    /// The Subscribed Contracts table's second column shows the REAL
    /// per-contract freshness/demand signal, not the retired MAD-governance
    /// state. `is_receiving_updates` drives the fresh/stale pill (only an
    /// active subscription keeps the cache current — `is_hosting` is NOT a
    /// freshness signal, PR #3699); `in_use` drives the in-use/idle pill
    /// (real demand: a local client or a downstream subscriber).
    #[test]
    fn contracts_table_shows_freshness_and_demand_pills() {
        use crate::node::network_status::ContractSnapshot;
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.contracts = vec![
            // Fresh + genuinely in use.
            ContractSnapshot {
                key_short: "FRESH...".to_string(),
                key_full: "FRESH_IN_USE".to_string(),
                instance_id: "FRESH_IN_USE".to_string(),
                subscribed_secs: 60,
                last_updated_secs: Some(10),
                is_receiving_updates: true,
                in_use: true,
            },
            // Not receiving updates and no demand → stale + idle.
            ContractSnapshot {
                key_short: "STALE...".to_string(),
                key_full: "STALE_IDLE".to_string(),
                instance_id: "STALE_IDLE".to_string(),
                subscribed_secs: 60,
                last_updated_secs: None,
                is_receiving_updates: false,
                in_use: false,
            },
        ];
        let html = build_contracts_card(&Some(snap));
        assert!(
            html.contains(r#"<span class="fresh-pill fresh-ok">fresh</span>"#),
            "receiving-updates contract must render the fresh pill — got:\n{html}"
        );
        assert!(
            html.contains(r#"<span class="fresh-pill use-active">in use</span>"#),
            "in-use contract must render the in-use pill — got:\n{html}"
        );
        assert!(
            html.contains(r#"<span class="fresh-pill fresh-stale">stale</span>"#),
            "non-receiving contract must render the stale pill — got:\n{html}"
        );
        assert!(
            html.contains(r#"<span class="fresh-pill use-idle">idle</span>"#),
            "no-demand contract must render the idle pill — got:\n{html}"
        );
        // The retired governance column must be gone.
        assert!(
            !html.contains("gov-pill"),
            "the retired MAD-governance column must not render — got:\n{html}"
        );
        assert!(
            html.contains(">Freshness<"),
            "the second column header should now be 'Freshness' — got:\n{html}"
        );
    }

    // ── Header / version badge guarantees ───────────────────────────────────

    /// Helper for header-element tests: pull a specific HTML element line
    /// out of the rendered homepage. We can't just take the first line
    /// containing the id, because the CSS block and JS bundle also
    /// reference these ids by name.
    fn extract_element_line(html: &str, anchor: &str) -> String {
        html.lines()
            .find(|l| l.contains(anchor) && l.trim_start().starts_with('<'))
            .unwrap_or_else(|| panic!("no HTML line containing {anchor:?} in homepage"))
            .to_string()
    }

    #[test]
    fn version_badge_data_attribute_matches_visible_text() {
        // The JS update check reads `data-version` and compares it
        // against the GitHub `tag_name`. If the attribute drifted away
        // from the visible "v{version}" text, the user would see one
        // version on the chip and the comparator would use another —
        // so lock that they always agree.
        //
        // Note: in unit tests there is no live NetworkStatusSnapshot,
        // so the rendered version is the "?" placeholder; the contract
        // we want is "attribute == visible text minus the leading v",
        // which holds for both the placeholder and the runtime value.
        let html = homepage_html();
        let line = extract_element_line(&html, "id=\"version-badge\"");
        let data_ver = line
            .split("data-version=\"")
            .nth(1)
            .and_then(|s| s.split('"').next())
            .expect("version badge must declare data-version");
        let visible = line
            .split('>')
            .nth(1)
            .and_then(|s| s.split('<').next())
            .expect("version badge must contain visible text");
        assert!(
            visible.starts_with('v'),
            "version chip text must start with 'v', got: {visible:?}"
        );
        assert_eq!(
            &visible[1..],
            data_ver,
            "data-version ({data_ver:?}) must equal the visible chip text without the leading 'v' ({visible:?})"
        );
    }

    #[test]
    fn update_badge_links_to_releases_and_starts_hidden() {
        // The badge must:
        //   1. Link to the GitHub releases page (so users land somewhere
        //      sensible when they click it).
        //   2. Open in a new tab with rel=noopener (we don't want the
        //      release page to navigate the dashboard frame).
        //   3. Start hidden — we surface it only after the JS update
        //      check confirms a newer version exists.
        let html = homepage_html();
        let line = extract_element_line(&html, "id=\"update-badge\"");
        assert!(
            line.contains("href=\"https://github.com/freenet/freenet-core/releases/latest\""),
            "update badge must link to the releases page, got: {line}"
        );
        assert!(
            line.contains("target=\"_blank\""),
            "update badge must open in a new tab"
        );
        assert!(
            line.contains("rel=\"noopener noreferrer\""),
            "update badge must use rel=noopener noreferrer for safety"
        );
        assert!(
            line.contains(" hidden"),
            "update badge must start hidden — JS unhides it only when an update is found"
        );
    }

    #[test]
    fn js_update_check_uses_localstorage_cache() {
        // Two guarantees the JS check makes about resource use:
        //   1. We compare semver, not string equality — otherwise
        //      "0.2.10" would look "older" than "0.2.9".
        //   2. We cache the GitHub response in localStorage so we don't
        //      hit the api.github.com rate limit on every refresh.
        // Pin both as substrings.
        assert!(
            JS.contains("compareSemver"),
            "JS must include the semver comparator the update check relies on"
        );
        assert!(
            JS.contains("localStorage") && JS.contains("freenet-update-check"),
            "JS must persist the update check in localStorage under the freenet-update-check key"
        );
    }

    #[test]
    fn js_update_check_core_stays_extractable_for_its_behavioral_test() {
        // #5102: caching only SUCCESS meant a rate-limited browser re-requested
        // on every single page load — the dashboard knocked hardest exactly
        // while the IP was already being refused. This check cannot move off
        // api.github.com the way the node's poll did (it runs in a browser, and
        // the quota-free github.com redirect sends no CORS headers), so backing
        // off is the only lever available here.
        //
        // The back-off is a small state machine, and substring pins cannot catch
        // a wiring error in one — so the real coverage is the executable
        // `update_check.test.mjs`, which extracts `createUpdateChecker` between
        // these markers and drives it under Node (mutation-verified: removing
        // the back-off fails it). What this Rust test guards is only that the
        // markers and the injectable factory survive, since silently losing them
        // would strand that test on code it can no longer extract.
        assert!(
            JS.contains("update-check:BEGIN") && JS.contains("update-check:END"),
            "the update-check core must stay bracketed by the update-check:BEGIN/END \
             markers so update_check.test.mjs can extract it (#5102)"
        );
        assert!(
            JS.contains("function createUpdateChecker(deps)"),
            "the update-check core must stay a dependency-injected factory so it can \
             be driven under Node without a browser (#5102)"
        );

        // Wiring, not just existence. update_check.test.mjs drives the factory in
        // ISOLATION, so a refactor that inlined a broken check into
        // checkForUpdate and orphaned the factory would keep both that test and
        // the assertions above green while shipping the bug. Pin that the
        // production entry point actually goes through the tested code.
        let (_, body) = JS
            .split_once("function checkForUpdate() {")
            .expect("checkForUpdate not found");
        let (body, _) = body
            .split_once("\n}\n")
            .expect("could not locate end of checkForUpdate");
        assert!(
            body.contains("createUpdateChecker({") && body.contains("checker.check("),
            "checkForUpdate must delegate to the tested createUpdateChecker factory, \
             not re-implement the check inline (#5102)"
        );
    }

    // ─── Demand-driven eviction card (piece A, #4642) ───────────────

    #[test]
    fn hosting_card_hidden_when_nothing_hosted() {
        // A fresh/idle node hosts nothing → the card is noise, hide it.
        let snap = base_snapshot(); // default hosting: contract_count == 0
        assert!(build_hosting_card(&Some(snap)).is_empty());
        assert!(build_hosting_card(&None).is_empty());
    }

    #[test]
    fn hosting_card_renders_budget_and_eviction_order() {
        use crate::node::network_status::{HostedContractEntry, HostingSnapshot};
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 256 * 1024 * 1024,
            used_bytes: 64 * 1024 * 1024,
            contract_count: 2,
            budget_evictions_total: 3,
            evictions_of_recently_read_total: 1,
            // Provider emits rows in eviction order (least-recently accessed
            // first — ascending `recency_seq`).
            contracts: vec![
                HostedContractEntry {
                    key_full: "VICTIM_FULL".to_string(),
                    key_short: "VICTIM...".to_string(),
                    size_bytes: 1024,
                    read_count: 0,
                    recency_seq: 0,
                    eviction_eligible: true,
                },
                HostedContractEntry {
                    key_full: "HOT_FULL".to_string(),
                    key_short: "HOT...".to_string(),
                    size_bytes: 2048,
                    read_count: 42,
                    recency_seq: 99,
                    eviction_eligible: false,
                },
            ],
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        assert!(
            html.contains("Contracts this node hosts"),
            "card title — got:\n{html}"
        );
        assert!(
            html.contains("64.0 MB / 256.0 MB"),
            "contract-state used/budget tile — got:\n{html}"
        );
        // This tile was labelled "RAM used" until 2026-09 and it is not RAM: it
        // is tracked contract STATE bytes against a ceiling on that state. An
        // operator read it as resident memory and reported a 4 GB node "near
        // full" while the process was using under 1 GB.
        //
        // Assert the whole label ELEMENT, not the phrase: the tooltip on this
        // same tile contains "contract state" in prose, so an unanchored
        // `contains` would survive deleting the label itself.
        assert!(
            html.contains(r#"<div class="g-norm-label">Contract state</div>"#),
            "state tile must be labelled as contract state, not memory — got:\n{html}"
        );
        // Pin the INVARIANT, not one spelling of its violation: any memory word
        // in this label re-creates the confusion, not just the string that
        // shipped. (`.claude/rules/browser-assets.md` rule 2.)
        for banned in [
            "RAM used",
            "Memory used",
            "Mem used",
            "RSS used",
            "RAM",
            "RSS",
        ] {
            assert!(
                !html.contains(&format!(">{banned}<")),
                "the state tile must not be labelled {banned:?}: it measures contract \
                 state bytes, not the node's resident memory — got:\n{html}"
            );
        }
        // The tooltip is the load-bearing half of the fix — the label says what
        // the number is, the tooltip says what it is NOT. Dropping `title=` from
        // the tile passed every test before this assertion existed.
        assert!(
            html.contains("Contract STATE bytes, not the node's resident memory"),
            "the state tile must carry its corrective tooltip — got:\n{html}"
        );
        // The tooltip must not restate the RAM-scaled DEFAULT as if it were the
        // only path: `budget_bytes` is "the RAM-scaled default, or the operator
        // override", further tightened to min(RAM, disk). An operator running
        // --max-hosting-storage would otherwise read a confident falsehood inside
        // the tooltip whose whole purpose is to stop a misreading of this tile.
        assert!(
            html.contains("max-hosting-storage") && html.contains("disk budget"),
            "the state tooltip must name the operator override and the disk-budget \
             floor, not just the RAM-scaled default — got:\n{html}"
        );
        // A non-zero "evicted w/ demand" count is NOT coloured. It is a
        // lifetime counter that any node running at its ceiling accumulates,
        // so colouring it on `> 0` kept the tile red on a healthy peer. (This
        // fixture has a non-zero count; the assertion used to demand red.)
        assert!(
            !html.contains("var(--danger") && !html.contains("var(--warn"),
            "a lifetime eviction count must not be styled as an alarm — got:\n{html}"
        );
        // The next-to-evict badge attaches to the first eligible row.
        let victim_idx = html.find("VICTIM_FULL").expect("victim row present");
        let hot_idx = html.find("HOT_FULL").expect("hot row present");
        let badge_idx = html.find("next to evict").expect("next-to-evict badge");
        assert!(
            victim_idx < hot_idx,
            "rows must be in eviction order (least-recently accessed first) — got:\n{html}"
        );
        assert!(
            badge_idx > victim_idx && badge_idx < hot_idx,
            "the next-to-evict badge must be on the victim (first) row — got:\n{html}"
        );
    }

    /// The eviction table must be ordered by a column it actually displays.
    ///
    /// Regression for #4830: the card rendered `Keep-score` and `Demand` — the
    /// demoted telemetry-only estimator that eviction does not read — while the
    /// rows arrived sorted by `recency_seq`, which was dropped in the dashboard
    /// mapping and never shown. The table was therefore sorted by an invisible
    /// column and labelled as sorted by one that had no effect on the order.
    ///
    /// Mutation-checked: re-adding a `Keep-score` header or dropping the
    /// `Recency` column fails this test.
    #[test]
    fn hosting_card_shows_the_column_it_is_sorted_by() {
        use crate::node::network_status::HostingSnapshot;
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 256 * 1024 * 1024,
            used_bytes: 64 * 1024 * 1024,
            contract_count: 2,
            contracts: vec![
                mk_hosted_entry_seq("COLD", 0, true),
                mk_hosted_entry_seq("WARM", 7, false),
            ],
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));

        assert!(
            html.contains(">Recency</button></th>"),
            "the ordering column must be a visible header — got:\n{html}"
        );
        // The dormant estimator must not be presented as a ranking column.
        assert!(
            !html.contains(">Keep-score<") && !html.contains(">Demand<"),
            "keep-score/demand are telemetry-only and must not be shown as \
             eviction ranking columns — got:\n{html}"
        );
        // `recency_seq == 0` is "not accessed since startup", not a real
        // sequence number, so it must not render as a bare 0.
        assert!(
            html.contains(">never<"),
            "recency_seq 0 must render as 'never', not 0 — got:\n{html}"
        );
        assert!(
            html.contains(">7<"),
            "a non-zero recency_seq must render its value — got:\n{html}"
        );
        // Displayed order must BE the recency order, not merely be labelled as
        // it. Without this the test would pass on an arbitrary row order.
        let cold_idx = html.find("COLD_FULL").expect("cold row present");
        let warm_idx = html.find("WARM_FULL").expect("warm row present");
        assert!(
            cold_idx < warm_idx,
            "rows must render least-recently-accessed first — got:\n{html}"
        );
    }

    /// The card must not carry the "piece A" badge, which was internal epic
    /// jargon rendered in `.g-mode-enforce` — the Governance card's
    /// *enforcement* red — so a decorative label wore the alarm colour.
    ///
    /// Without this pin, restoring the span leaves the suite green.
    #[test]
    fn hosting_card_has_no_piece_a_badge() {
        use crate::node::network_status::HostingSnapshot;
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 256 * 1024 * 1024,
            used_bytes: 64 * 1024 * 1024,
            contract_count: 1,
            contracts: vec![mk_hosted_entry_seq("A", 0, true)],
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        assert!(
            !html.contains("piece A"),
            "the internal epic label must not appear on an operator surface — got:\n{html}"
        );
        assert!(
            !html.contains("g-mode-enforce"),
            "the eviction card must not borrow the governance enforcement-red \
             badge style — got:\n{html}"
        );
    }

    /// A contract pinned by a local client or downstream subscriber sorts to
    /// the top of this table when it has never been read, because the
    /// cache-side sort cannot see subscriber counts — yet the real sweep
    /// evicts it LAST. Without a marker it is indistinguishable from the most
    /// evictable row, which is the confusion the "in use" badge exists to
    /// prevent.
    #[test]
    fn hosting_card_marks_pinned_rows_as_in_use() {
        use crate::node::network_status::HostingSnapshot;
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 256 * 1024 * 1024,
            used_bytes: 64 * 1024 * 1024,
            contract_count: 2,
            contracts: vec![
                // Never read AND pinned: sorts first, but is not the victim.
                mk_hosted_entry_seq("PINNED", 0, false),
                mk_hosted_entry_seq("EVICTABLE", 5, true),
            ],
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        let pinned_idx = html.find("PINNED_FULL").expect("pinned row present");
        let evictable_idx = html.find("EVICTABLE_FULL").expect("evictable row present");
        let badge_idx = html.find(">in use<").expect("in-use badge present");
        assert!(
            badge_idx > pinned_idx && badge_idx < evictable_idx,
            "the in-use badge must sit on the pinned row — got:\n{html}"
        );
        // Exactly one row is pinned, so exactly one badge.
        assert_eq!(
            html.matches(">in use<").count(),
            1,
            "only the pinned row may carry the in-use badge — got:\n{html}"
        );
    }

    /// The footer must not claim a ranking the card cannot actually show.
    ///
    /// Regression for #4830: it read "the N most-evictable … (lowest keep-score
    /// first)", which was wrong twice over — keep-score does not order the
    /// sweep, and the cache-side sort covers only the zero-subscriber tier.
    #[test]
    fn hosting_card_footer_does_not_claim_keep_score_ordering() {
        use crate::node::network_status::HostingSnapshot;
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 256 * 1024 * 1024,
            used_bytes: 64 * 1024 * 1024,
            // More hosted than rendered, so the footer appears.
            contract_count: 500,
            contracts: vec![mk_hosted_entry_seq("A", 0, true)],
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        assert!(
            html.contains("of 500 hosted contracts"),
            "footer should report the full hosted count — got:\n{html}"
        );
        assert!(
            !html.to_lowercase().contains("keep-score first"),
            "footer must not claim keep-score ordering — got:\n{html}"
        );
        // The subscriber-tier caveat is the honest part; keep it pinned so a
        // future copy edit cannot quietly drop it.
        assert!(
            html.contains("no subscribers"),
            "footer must state that this is only the zero-subscriber ordering \
             — got:\n{html}"
        );
        // `recency_seq` is ALSO advanced by `record_abandonment` when a
        // contract loses its last subscriber, so any copy calling this an
        // access/read ordering misrepresents a just-abandoned contract.
        //
        // This blocklist is ILLUSTRATIVE, NOT EXHAUSTIVE: it catches the
        // phrasings that actually shipped, but an equivalent rewording
        // ("accessed at", "time since last read", "recently accessed") would
        // pass. A green run here is therefore evidence, not proof — if you are
        // editing this copy, re-check the claim against `record_abandonment`
        // rather than trusting the test.
        for banned in [
            "least-recently accessed",
            "least-recently read",
            "last accessed",
            "last read",
        ] {
            assert!(
                !html.contains(banned),
                "user-visible copy must not describe eviction recency as an \
                 access time (found {banned:?}) — abandonment advances it too \
                 — got:\n{html}"
            );
        }
    }

    fn mk_hosted_entry_seq(
        key: &str,
        recency_seq: u64,
        eviction_eligible: bool,
    ) -> crate::node::network_status::HostedContractEntry {
        let mut e = mk_hosted_entry(key, eviction_eligible);
        e.recency_seq = recency_seq;
        e
    }

    /// Ordering is by `recency_seq`; use `mk_hosted_entry_seq` when a test
    /// cares about the order. This helper leaves it at 0 ("never accessed").
    fn mk_hosted_entry(
        key: &str,
        eviction_eligible: bool,
    ) -> crate::node::network_status::HostedContractEntry {
        use crate::node::network_status::HostedContractEntry;
        HostedContractEntry {
            key_full: format!("{key}_FULL"),
            key_short: format!("{key}..."),
            size_bytes: 1024,
            read_count: 0,
            recency_seq: 0,
            eviction_eligible,
        }
    }

    #[test]
    fn hosting_card_badges_first_eligible_row_not_lowest_score() {
        use crate::node::network_status::HostingSnapshot;
        // The lowest-keep-score row is eviction-INELIGIBLE (within min_ttl or
        // in use), so the real over-budget sweep would SKIP it. The badge must
        // land on the first ELIGIBLE row instead — badging the lowest-score row
        // would mislabel an eviction-exempt contract (the finding this fixes).
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 256 * 1024 * 1024,
            used_bytes: 300 * 1024 * 1024, // over budget
            contract_count: 2,
            budget_evictions_total: 0,
            evictions_of_recently_read_total: 0,
            contracts: vec![
                // Lowest score, but pinned (in use / within TTL) → not eligible.
                mk_hosted_entry("PINNED", false),
                // Higher score, but actually eligible → this is the real victim.
                mk_hosted_entry("EVICTABLE", true),
            ],
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        let pinned_idx = html.find("PINNED_FULL").expect("pinned row present");
        let evictable_idx = html.find("EVICTABLE_FULL").expect("evictable row present");
        let badge_idx = html
            .find("next to evict")
            .expect("next-to-evict badge present");
        assert!(
            badge_idx > evictable_idx,
            "badge must be on the EVICTABLE (eligible) row, not the pinned \
             lowest-score row — got:\n{html}"
        );
        // The pinned row (rendered first) must NOT carry the badge.
        assert!(
            !(badge_idx > pinned_idx && badge_idx < evictable_idx),
            "the pinned lowest-score row must not be badged — got:\n{html}"
        );
    }

    #[test]
    fn hosting_card_no_badge_when_nothing_eligible() {
        use crate::node::network_status::HostingSnapshot;
        // Every hosted contract is within-TTL / in use → the sweep can evict
        // none of them right now, so NO row is labelled "next to evict".
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 256 * 1024 * 1024,
            used_bytes: 300 * 1024 * 1024,
            contract_count: 2,
            budget_evictions_total: 0,
            evictions_of_recently_read_total: 0,
            contracts: vec![mk_hosted_entry("A", false), mk_hosted_entry("B", false)],
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        assert!(
            html.contains("Contracts this node hosts"),
            "card still renders (hosting > 0) — got:\n{html}"
        );
        assert!(
            !html.contains("next to evict"),
            "no row may be badged when nothing is eviction-eligible — got:\n{html}"
        );
    }

    // ─── Disk-usage tiles (follow-up to #4683/#4702) ────────────────

    #[test]
    fn hosting_card_disk_tiles_show_measuring_before_seed() {
        use crate::node::network_status::HostingSnapshot;
        // Disk fields default to `None` (tracker not yet seeded / budget not
        // yet recomputed). The panel must render "measuring…" rather than a
        // bogus 0 B or an astronomical u64::MAX byte count.
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 256 * 1024 * 1024,
            used_bytes: 64 * 1024 * 1024,
            contract_count: 1,
            budget_evictions_total: 0,
            evictions_of_recently_read_total: 0,
            contracts: vec![mk_hosted_entry("A", false)],
            disk_state_bytes: None,
            disk_db_bytes: None,
            disk_wasm_bytes: None,
            disk_compile_cache_bytes: None,
            disk_webapp_cache_bytes: None,
            disk_total_bytes: None,
            disk_budget_bytes: None,
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        assert!(
            html.contains("Disk used"),
            "disk-used tile label present — got:\n{html}"
        );
        assert!(
            html.contains("Disk budget"),
            "disk-budget tile label present — got:\n{html}"
        );
        assert!(
            html.contains("Disk headroom"),
            "disk-headroom tile label present — got:\n{html}"
        );
        let measuring_count = html.matches("measuring…").count();
        assert_eq!(
            measuring_count, 3,
            "all three disk tiles must show 'measuring…' pre-seed — got:\n{html}"
        );
        assert!(
            !html.contains("18446744073709551615"),
            "u64::MAX must never leak into the rendered disk budget — got:\n{html}"
        );
    }

    #[test]
    fn hosting_card_disk_tiles_render_seeded_values() {
        use crate::node::network_status::HostingSnapshot;
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 256 * 1024 * 1024,
            used_bytes: 64 * 1024 * 1024,
            contract_count: 1,
            budget_evictions_total: 0,
            evictions_of_recently_read_total: 0,
            contracts: vec![mk_hosted_entry("A", false)],
            // #5007: the database directory is far bigger than the live rows;
            // the gap is dead space. It is reported, not part of the total.
            disk_state_bytes: Some(40 * 1024 * 1024),
            disk_db_bytes: Some(100 * 1024 * 1024),
            disk_wasm_bytes: Some(20 * 1024 * 1024),
            disk_compile_cache_bytes: Some(5 * 1024 * 1024),
            disk_webapp_cache_bytes: Some(7 * 1024 * 1024),
            disk_total_bytes: Some(65 * 1024 * 1024),
            disk_budget_bytes: Some(500 * 1024 * 1024),
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        assert!(
            !html.contains("measuring…"),
            "seeded snapshot must not show 'measuring…' — got:\n{html}"
        );
        assert!(
            html.contains("65.0 MB"),
            "disk-used total tile — got:\n{html}"
        );
        assert!(html.contains("500.0 MB"), "disk-budget tile — got:\n{html}");
        // Headroom = budget(500) - used(65) = 435 MB.
        assert!(
            html.contains("435.0 MB"),
            "disk-headroom tile (budget - used) — got:\n{html}"
        );
        // Breakdown surfaced in the title tooltip.
        assert!(
            html.contains("State: 40.0 MB")
                && html.contains("WASM: 20.0 MB")
                && html.contains("Compile cache: 5.0 MB"),
            "per-component breakdown in tooltip — got:\n{html}"
        );
        // #5007: the tooltip reports the measured database size and its dead
        // space, and the webapp cache, marked as not counted in "disk used".
        assert!(
            html.contains(
                "not counted in disk used: database file: 100.0 MB (about 60.0 MB more than state"
            ),
            "tooltip must show the measured database size and its dead space — got:\n{html}"
        );
        assert!(
            html.contains("this user): 7.0 MB"),
            "tooltip must report the webapp cache — got:\n{html}"
        );
        // The explanatory paragraph must name the pressures that can actually
        // trigger a sweep. It used to claim the floor was "min(RAM budget,
        // disk budget)", and this assertion pinned that wording — which is how
        // the claim outlived the two axes added since: the contract-memory
        // ceiling (#5325, counted since #5647) and cost pressure (#4861). Pin
        // the axes, not the phrasing, so adding a fifth fails here instead of
        // going unnoticed.
        for axis in [
            "state bytes",
            "disk",
            "memory hosted contracts hold",
            "update work",
        ] {
            assert!(
                html.contains(axis),
                "explanatory paragraph must name the {axis:?} eviction pressure \
                 — got:\n{html}"
            );
        }
    }

    /// A reported gauge that has not been measured yet (`None` until its
    /// directory is first read, #5007) shows as "not measured" without hiding
    /// the budgeted breakdown, and an allocated database smaller than the
    /// logical state shows a 0 difference rather than wrapping.
    #[test]
    fn hosting_card_disk_breakdown_with_unmeasured_and_small_db() {
        use crate::node::network_status::HostingSnapshot;
        let mut snap = base_snapshot();
        // Non-empty hosting fields: an empty snapshot renders no card at all.
        snap.hosting = HostingSnapshot {
            budget_bytes: 256 * 1024 * 1024,
            used_bytes: 64 * 1024 * 1024,
            contract_count: 1,
            contracts: vec![mk_hosted_entry("A", false)],
            disk_state_bytes: Some(40 * 1024 * 1024),
            disk_db_bytes: None,
            disk_wasm_bytes: Some(20 * 1024 * 1024),
            disk_compile_cache_bytes: Some(5 * 1024 * 1024),
            disk_webapp_cache_bytes: None,
            disk_total_bytes: Some(65 * 1024 * 1024),
            disk_budget_bytes: Some(500 * 1024 * 1024),
            ..Default::default()
        };
        let mut unmeasured = base_snapshot();
        unmeasured.hosting = snap.hosting.clone();
        let html = build_hosting_card(&Some(unmeasured));
        assert!(
            html.contains("State: 40.0 MB")
                && html.contains("database file: not measured")
                && html.contains("this user): not measured"),
            "unmeasured gauges must not hide the breakdown — got:\n{html}"
        );

        snap.hosting.disk_db_bytes = Some(30 * 1024 * 1024);

        let html = build_hosting_card(&Some(snap));
        assert!(
            html.contains("database file: 30.0 MB (about 0 B more than state"),
            "a database smaller than state must not wrap — got:\n{html}"
        );
    }

    /// The resident-overhead axis (#5325, #5647) renders as MEMORY in bytes.
    ///
    /// Before #5647 it rendered as contract SLOTS, because the figure was
    /// `contract_count * 1 MiB`, a count wearing memory units. It is now the
    /// counted bytes hosted contracts hold in RAM, so bytes are the honest unit.
    #[test]
    fn hosting_card_renders_memory_axis_as_bytes() {
        use crate::node::network_status::HostingSnapshot;
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 256 * 1024 * 1024,
            used_bytes: 1024,
            contract_count: 30,
            contracts: vec![mk_hosted_entry("A", false)],
            resident_overhead_budget_bytes: 100 * 1024 * 1024,
            resident_overhead_bytes: 30 * 1024 * 1024,
            tier0_count_cap: 8_192,
            tier0_contract_count: 25,
            evictions_by_axis: [0, 7, 3, 2, 1, 9],
            evictions_by_tier: [18, 3, 1],
            shadow_prices: [0.0, 0.0, 0.0, 0.0, 0.0, 0.25],
            offer_declined_total: 5,
            alt_retrievability_samples: 40,
            alt_retrievability_skill: Some(0.18),
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        assert!(
            html.contains("Contract memory") && html.contains("30.0 MB / 100.0 MB"),
            "memory axis must render as bytes — got:\n{html}"
        );
        assert!(
            html.contains(">70.0 MB<"),
            "memory headroom = budget(100 MB) - used(30 MB) — got:\n{html}"
        );
        assert!(
            html.contains("25 unsubscribed / 8192 Tier-0 bound; 9 count-bound evictions"),
            "Hosted tooltip must render Tier-0 count, cap, and count-bound evictions; got:\n{html}"
        );
        assert!(
            html.contains("tier0_count=2.500e-1")
                && html.contains("Victim tiers [unsub=18, down_sub=3, local_sub=1]"),
            "shadow tooltip must render 6th axis shadow price and victim tier breakdown; got:\n{html}"
        );
        assert!(
            html.contains(
                r#"<div class="g-norm-label">Memory-axis evictions</div><div class="g-norm-value">7</div>"#
            ),
            "memory-axis eviction counter must bind to its tile value; got:\n{html}"
        );
        assert!(
            html.contains(
                r#"<div class="g-norm-label">Cost-axis evictions</div><div class="g-norm-value">6</div>"#
            ),
            "cost-axis eviction counter must sum CPU+BW+msgs axes; got:\n{html}"
        );
        assert!(
            html.contains(
                r#"<div class="g-norm-label">Offers declined</div><div class="g-norm-value">5</div>"#
            ),
            "offers declined counter must bind to its tile value; got:\n{html}"
        );
        assert!(
            html.contains("+0.18 (40 obs)"),
            "P_alt(d) prequential skill tile must display skill and sample count; got:\n{html}"
        );
        assert!(
            !html.contains("Contract slots used") && !html.contains("Slots free"),
            "the slot tiles are gone: there is no per-contract constant to divide by — got:\n{html}"
        );
    }

    /// When Tier-0 unsubscribed contracts are the closest ceiling (at or above
    /// the installed cap), `tier-0 contracts` wins the Closest limit banner
    /// with neutral cache styling, and over-cap renders `over_note`.
    #[test]
    fn hosting_card_renders_tier0_contracts_as_closest_limit_and_over_note() {
        use crate::node::network_status::HostingSnapshot;

        // At-cap case (8192 of 8192 = 100%) against low disk/mem utilisation.
        let mut at_cap = base_snapshot();
        at_cap.hosting = HostingSnapshot {
            budget_bytes: 1024 * 1024 * 1024,
            used_bytes: 10 * 1024 * 1024,
            contract_count: 8_200,
            resident_overhead_budget_bytes: 512 * 1024 * 1024,
            resident_overhead_bytes: 64 * 1024 * 1024,
            tier0_count_cap: 8_192,
            tier0_contract_count: 8_192,
            ..Default::default()
        };
        let html_at_cap = build_hosting_card(&Some(at_cap));
        let strips_at_cap = binding_strips(&html_at_cap);
        assert!(
            strips_at_cap.contains("Closest limit")
                && strips_at_cap.contains("tier-0 contracts")
                && strips_at_cap.contains("8192 of 8192"),
            "tier-0 contracts must win the Closest limit strip at cap; got:\n{strips_at_cap}"
        );
        assert!(
            !strips_at_cap.contains("var(--danger") && !strips_at_cap.contains("var(--warn"),
            "tier-0 contracts is a cache ceiling and must render neutral at cap; got:\n{strips_at_cap}"
        );
        assert!(
            !strips_at_cap.contains("Over the Tier-0 count bound"),
            "at-cap (not strictly over) must not render over_note; got:\n{strips_at_cap}"
        );

        // Over-cap case (12000 of 8192) renders over_note with neutral cache styling.
        let mut over_cap = base_snapshot();
        over_cap.hosting = HostingSnapshot {
            budget_bytes: 1024 * 1024 * 1024,
            used_bytes: 10 * 1024 * 1024,
            contract_count: 12_000,
            resident_overhead_budget_bytes: 512 * 1024 * 1024,
            resident_overhead_bytes: 64 * 1024 * 1024,
            tier0_count_cap: 8_192,
            tier0_contract_count: 12_000,
            ..Default::default()
        };
        let html_over = build_hosting_card(&Some(over_cap));
        let strips_over = binding_strips(&html_over);
        assert!(
            strips_over.contains("tier-0 contracts")
                && strips_over.contains("12000 of 8192")
                && strips_over.contains("Over the Tier-0 count bound"),
            "over-cap tier-0 contracts must render over_note; got:\n{strips_over}"
        );
        assert!(
            !strips_over.contains("var(--danger") && !strips_over.contains("var(--warn"),
            "tier-0 contracts cache ceiling must stay neutral even when over cap; got:\n{strips_over}"
        );

        // Zero cap (`tier0_count_cap == 0`, e.g. default snapshot) skips the axis.
        let mut zero_cap = base_snapshot();
        zero_cap.hosting = HostingSnapshot {
            budget_bytes: 1024 * 1024 * 1024,
            used_bytes: 10 * 1024 * 1024,
            contract_count: 50,
            tier0_count_cap: 0,
            tier0_contract_count: 50,
            ..Default::default()
        };
        let html_zero = build_hosting_card(&Some(zero_cap));
        let strips_zero = binding_strips(&html_zero);
        assert!(
            !strips_zero.contains("tier-0 contracts"),
            "zero tier0_count_cap must skip tier-0 contracts from Closest limit; got:\n{strips_zero}"
        );
    }

    /// The card shows several independent ceilings; it must say which one is
    /// closest to binding.
    ///
    /// Measured on a live low-RAM peer: 34% of the state-byte budget, 1% of
    /// the disk budget, 99.2% of the contract-memory ceiling. All three rendered
    /// as identical muted tiles, so the only number that mattered was
    /// indistinguishable from the two with room to spare.
    #[test]
    fn hosting_card_names_the_closest_limit() {
        use crate::node::network_status::HostingSnapshot;
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            // State bytes: 34% used.
            budget_bytes: 1000,
            used_bytes: 340,
            // Contract memory: 99% used — this is the binding axis.
            contract_count: 99,
            resident_overhead_budget_bytes: 100,
            resident_overhead_bytes: 99,
            // Disk: 1% used.
            disk_total_bytes: Some(10),
            disk_budget_bytes: Some(1000),
            contracts: vec![mk_hosted_entry("A", true)],
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        assert!(
            html.contains("Closest limit:") && html.contains("contract memory"),
            "the binding axis must be named — got:\n{html}"
        );
        assert!(
            html.contains("99 B of 100 B"),
            "the binding axis detail must show its own units — got:\n{html}"
        );
        // Naming it is the whole signal. It is NOT coloured: a contract-memory ceiling
        // is a cache ceiling and 99% is where a busy node is supposed to sit
        // (this test used to assert red here, which is the false alarm
        // `hosting_card_full_cache_axis_is_not_an_alarm` now pins against).
        let strips = binding_strips(&html);
        assert!(
            !strips.contains("var(--danger") && !strips.contains("var(--warn"),
            "a nearly-full cache axis is normal and must not be coloured — got:\n{strips}"
        );
    }

    /// The "Closest limit" strips only, so a colour assertion cannot be
    /// satisfied (or tripped) by some other tile on the card.
    fn binding_strips(html: &str) -> &str {
        let start = html
            .find(r#"<div class="hz-binding""#)
            .expect("the card must render a closest-limit strip");
        let len = html[start..]
            .find(r#"<div class="g-verdict-row">"#)
            .expect("the tiles follow the strip");
        &html[start..start + len]
    }

    /// A full cache is the steady state, not an alarm.
    ///
    /// Reported from a live peer: "Closest limit: contract memory — 508 of 508
    /// (100%)" over a solid red bar. Nothing was wrong. A cache is supposed to
    /// be full: the sweep trims back to the budget and stops, so a busy node
    /// sits at or around N of N for as long as it stays busy. The strip
    /// coloured purely on utilisation and so was red on every peer doing the
    /// most useful work. Same for contract state, which nova's own peer showed
    /// at "1023.9 MB of 1.0 GB (100%)".
    #[test]
    fn hosting_card_full_cache_axis_is_not_an_alarm() {
        use crate::node::network_status::HostingSnapshot;
        for (label, hosting) in [
            (
                "slots exactly full",
                HostingSnapshot {
                    budget_bytes: 1000,
                    used_bytes: 100,
                    contract_count: 508,
                    resident_overhead_budget_bytes: 508,
                    resident_overhead_bytes: 508,
                    contracts: vec![mk_hosted_entry("A", true)],
                    ..Default::default()
                },
            ),
            (
                "state a hair under full",
                HostingSnapshot {
                    budget_bytes: 1_000_000,
                    used_bytes: 999_900,
                    contract_count: 5,
                    resident_overhead_budget_bytes: 508,
                    resident_overhead_bytes: 5,
                    contracts: vec![mk_hosted_entry("A", true)],
                    ..Default::default()
                },
            ),
        ] {
            let mut snap = base_snapshot();
            snap.hosting = hosting;
            let html = build_hosting_card(&Some(snap));
            let strips = binding_strips(&html);
            assert!(
                strips.contains("(100%)"),
                "{label}: fixture must render at 100% — got:\n{strips}"
            );
            assert!(
                !strips.contains("var(--danger") && !strips.contains("var(--warn"),
                "{label}: a full cache axis must render neutral — got:\n{strips}"
            );
            assert!(
                strips.contains("var(--text-muted"),
                "{label}: the bar must still be drawn, in the neutral tone — got:\n{strips}"
            );
            assert!(
                strips.contains("Full is normal here"),
                "{label}: a full bar must say in words that full is normal — got:\n{strips}"
            );
        }
    }

    /// Below the point where a reader would wonder, the strip says nothing extra.
    #[test]
    fn hosting_card_cache_axis_with_room_carries_no_note() {
        use crate::node::network_status::HostingSnapshot;
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 1000,
            used_bytes: 500,
            contract_count: 5,
            resident_overhead_budget_bytes: 100,
            resident_overhead_bytes: 5,
            contracts: vec![mk_hosted_entry("A", true)],
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        assert!(
            !html.contains("hz-binding-note"),
            "a half-full cache needs no explanation — got:\n{html}"
        );
    }

    /// "Full is normal" is only said of a bar that prints as full. At 76% the
    /// bar visibly has room and the sentence would be false.
    #[test]
    fn hosting_card_does_not_call_a_part_full_cache_full() {
        use crate::node::network_status::HostingSnapshot;
        for count in [76, 99] {
            let mut snap = base_snapshot();
            snap.hosting = HostingSnapshot {
                budget_bytes: 1000,
                used_bytes: 100,
                contract_count: count,
                resident_overhead_budget_bytes: 100,
                resident_overhead_bytes: count,
                contracts: vec![mk_hosted_entry("A", true)],
                ..Default::default()
            };
            let html = build_hosting_card(&Some(snap));
            let strips = binding_strips(&html);
            assert!(
                strips.contains(&format!("({count}%)")) && !strips.contains("hz-binding-note"),
                "a cache at {count}% is neither full nor over and needs no note — got:\n{strips}"
            );
        }
    }

    /// OVER a cache ceiling is not an alarm either. It is the eviction sweep's
    /// trigger, and on the slot axis a busy node spends much of its time a few
    /// contracts over: the sweep only fires after ~2.5 minutes over, trims to
    /// exactly N, and the next arrival puts it over again. At the 128-slot
    /// floor a single extra contract prints as 101%, so colouring "over" would
    /// keep the smallest peers amber in normal operation. It is described in
    /// words, never coloured.
    #[test]
    fn hosting_card_over_budget_cache_axis_is_explained_not_coloured() {
        use crate::node::network_status::HostingSnapshot;
        for (count, budget, printed) in [
            // One over at a small budget.
            (129, 128, "129 B of 128 B (101%)"),
            // One over on a bigger node: prints as 100%, but the detail text
            // says 509 B of 508 B, so the note must say "over" and not "full".
            (509, 508, "509 B of 508 B (100%)"),
            // Well over.
            (120, 100, "120 B of 100 B (120%)"),
        ] {
            let mut snap = base_snapshot();
            snap.hosting = HostingSnapshot {
                budget_bytes: 1000,
                used_bytes: 100,
                contract_count: count,
                resident_overhead_budget_bytes: budget,
                resident_overhead_bytes: count,
                contracts: vec![mk_hosted_entry("A", true)],
                ..Default::default()
            };
            let html = build_hosting_card(&Some(snap));
            let strips = binding_strips(&html);
            assert!(
                strips.contains(printed),
                "fixture must render as {printed} — got:\n{strips}"
            );
            assert!(
                !strips.contains("var(--warn") && !strips.contains("var(--danger"),
                "{printed}: an over-budget cache axis must not be coloured — got:\n{strips}"
            );
            assert!(
                strips.contains("A little over is normal") && !strips.contains("Full is normal"),
                "{printed}: over must be described as over, not as full — got:\n{strips}"
            );
        }

        // The state-byte axis has its own wording: crossing it evicts at once.
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 100,
            used_bytes: 150,
            contract_count: 1,
            resident_overhead_budget_bytes: 100,
            resident_overhead_bytes: 1,
            contracts: vec![mk_hosted_entry("A", true)],
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        let strips = binding_strips(&html);
        assert!(
            strips.contains("how eviction is triggered")
                && !strips.contains("var(--warn")
                && !strips.contains("var(--danger"),
            "an over-budget state axis is explained, not coloured — got:\n{strips}"
        );
    }

    /// Disk is not a cache: filling it refuses writes, so it keeps the
    /// utilisation thresholds the cache axes lost.
    #[test]
    fn hosting_card_disk_axis_still_warns_as_it_fills() {
        use crate::node::network_status::HostingSnapshot;
        for (used, shown, colour, other) in [
            (740, "(74%)", "var(--text-muted", "var(--warn"),
            (750, "(75%)", "var(--warn", "var(--danger"),
            (899, "(90%)", "var(--danger", "var(--warn"),
            (1100, "(110%)", "var(--danger", "var(--warn"),
        ] {
            let mut snap = base_snapshot();
            snap.hosting = HostingSnapshot {
                budget_bytes: 1000,
                used_bytes: 10,
                contract_count: 1,
                resident_overhead_budget_bytes: 100,
                resident_overhead_bytes: 1,
                disk_total_bytes: Some(used),
                disk_budget_bytes: Some(1000),
                contracts: vec![mk_hosted_entry("A", true)],
                ..Default::default()
            };
            let html = build_hosting_card(&Some(snap));
            let strips = binding_strips(&html);
            assert!(
                strips.contains("<strong>disk</strong>") && strips.contains(shown),
                "disk at {used}/1000 must be the closest limit at {shown} — got:\n{strips}"
            );
            assert!(
                strips.contains(colour) && !strips.contains(other),
                "disk at {shown} must be {colour} — got:\n{strips}"
            );
        }
    }

    /// A full cache must not hide a disk that is genuinely running out.
    ///
    /// The strip names the single highest-utilisation axis. Before full cache
    /// axes went neutral that was harmless, since whichever axis won was red
    /// anyway. Now a contract-memory ceiling at its normal 100% would outrank a disk at
    /// 95% and the one real warning on the card would disappear behind a grey
    /// bar, so any other axis in a warning state gets its own strip.
    #[test]
    fn hosting_card_full_cache_does_not_hide_a_disk_warning() {
        use crate::node::network_status::HostingSnapshot;
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 1000,
            used_bytes: 100,
            contract_count: 508,
            resident_overhead_budget_bytes: 508,
            resident_overhead_bytes: 508,
            disk_total_bytes: Some(950),
            disk_budget_bytes: Some(1000),
            contracts: vec![mk_hosted_entry("A", true)],
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        let strips = binding_strips(&html);
        assert!(
            strips.contains("Closest limit: <strong>contract memory</strong>"),
            "the highest-utilisation axis is still the closest — got:\n{strips}"
        );
        assert!(
            strips.contains("Also near its limit: <strong>disk</strong>")
                && strips.contains("var(--danger"),
            "a disk at 95% must get its own red strip — got:\n{strips}"
        );
        assert!(
            !strips.contains("<strong>contract state</strong>"),
            "an axis with room to spare gets no strip — got:\n{strips}"
        );
        assert_eq!(
            strips.matches(r#"class="hz-binding""#).count(),
            2,
            "exactly the closest axis plus the one in a warning state — got:\n{strips}"
        );

        // A disk that is itself over its limit, behind a cache that is further
        // over, must not be introduced as merely "near" its limit.
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 1000,
            used_bytes: 100,
            contract_count: 130,
            resident_overhead_budget_bytes: 100,
            resident_overhead_bytes: 130,
            disk_total_bytes: Some(1200),
            disk_budget_bytes: Some(1000),
            contracts: vec![mk_hosted_entry("A", true)],
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        let strips = binding_strips(&html);
        assert!(
            strips.contains("Closest limit: <strong>contract memory</strong>")
                && strips.contains("Also over its limit: <strong>disk</strong>")
                && strips.contains("new writes are being refused"),
            "a disk over its limit must say so — got:\n{strips}"
        );

        // Exactly full is already refusing writes. "Refused once this is full"
        // would describe the present as the future.
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 1000,
            used_bytes: 100,
            contract_count: 1,
            resident_overhead_budget_bytes: 100,
            resident_overhead_bytes: 1,
            disk_total_bytes: Some(1000),
            disk_budget_bytes: Some(1000),
            contracts: vec![mk_hosted_entry("A", true)],
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        let strips = binding_strips(&html);
        assert!(
            strips.contains("(100%)")
                && strips.contains("new writes are being refused")
                && !strips.contains("once this is full"),
            "a disk exactly at its limit is refusing writes now — got:\n{strips}"
        );
    }

    /// The lowest-utilisation axis must NOT be the one reported.
    #[test]
    fn hosting_card_picks_the_highest_utilisation_axis() {
        use crate::node::network_status::HostingSnapshot;
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            // State bytes 90% — the binding axis here.
            budget_bytes: 1000,
            used_bytes: 900,
            // Slots only 10%.
            contract_count: 10,
            resident_overhead_budget_bytes: 100,
            resident_overhead_bytes: 10,
            contracts: vec![mk_hosted_entry("A", true)],
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        assert!(
            html.contains("Closest limit:") && html.contains("contract state"),
            "state bytes at 90% must outrank slots at 10% — got:\n{html}"
        );
        assert!(
            !html.contains("Closest limit: <strong>contract memory"),
            "the slack axis must not be reported as closest — got:\n{html}"
        );
    }

    /// Over budget must render as over budget, not as a clamped 100%.
    ///
    /// This state is reachable and important, not an error case: exceeding the
    /// contract-state budget IS the eviction trigger, and the slot axis sits
    /// over its ceiling for the whole ~2.5 minute sustained window before
    /// anything is shed. Clamping the percentage produced "150 of 100 (100%)"
    /// — a line that contradicts its own detail text and hides how far over
    /// the node is at exactly the moment that matters.
    #[test]
    fn hosting_card_shows_true_percentage_when_over_budget() {
        use crate::node::network_status::HostingSnapshot;
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 100,
            used_bytes: 150,
            contract_count: 1,
            contracts: vec![mk_hosted_entry("A", true)],
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        assert!(
            html.contains("150%"),
            "an over-budget axis must report its true percentage — got:\n{html}"
        );
        assert!(
            !html.contains("(100%)"),
            "no percentage on the card may be clamped to 100% — the RAM-used \
             tile had the same clamp and disagreed with the strip — got:\n{html}"
        );
        // The RAM-used tile must agree with the strip, not clamp separately.
        assert!(
            html.contains("150 B / 100 B (150%)"),
            "the RAM-used tile must report the true percentage too — got:\n{html}"
        );
        // The bar itself is still capped: a fill cannot overflow its track.
        assert!(
            html.contains("width: 100.0%"),
            "the bar width must stay clamped at 100% — got:\n{html}"
        );
    }

    /// An unconfigured or not-yet-measured budget is not "100% full".
    ///
    /// The disk budget is an `Option` precisely because the tracker is
    /// unseeded early in a node's life; treating an absent or zero
    /// denominator as full would report a phantom emergency on every fresh
    /// start.
    #[test]
    fn hosting_card_skips_unconfigured_axes_when_picking_closest_limit() {
        use crate::node::network_status::HostingSnapshot;
        let mut snap = base_snapshot();
        snap.hosting = HostingSnapshot {
            budget_bytes: 1000,
            used_bytes: 100,
            contract_count: 5,
            // A slot budget of 0 means "not configured", NOT "no slots left".
            resident_overhead_budget_bytes: 0,
            resident_overhead_bytes: 5,
            // Disk tracker unseeded.
            disk_total_bytes: None,
            disk_budget_bytes: None,
            contracts: vec![mk_hosted_entry("A", true)],
            ..Default::default()
        };
        let html = build_hosting_card(&Some(snap));
        assert!(
            html.contains("Closest limit:") && html.contains("contract state"),
            "the one configured axis must be reported — got:\n{html}"
        );
        assert!(
            !html.contains("contract memory</strong>"),
            "an unconfigured axis must not be ranked at all — got:\n{html}"
        );
    }

    // ─── Normal states must not be styled as alarms ────────────────────
    //
    // Each of these pins a state that every healthy node passes through, or
    // rests in, and that the dashboard used to present in warning colours.
    // SCOPE: they assert emitted markup and stylesheet text. They do not load
    // a browser, so they cannot see a colour applied by some other rule.

    /// A node that has just joined is connected only to a gateway. That is
    /// the first step of joining, not a firewall fault.
    #[test]
    fn status_card_does_not_diagnose_a_firewall_while_still_joining() {
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.gateway_only_persisting = false;
        snap.health = HealthLevel::Connecting;
        let html = build_status_card(&Some(snap));
        assert!(
            html.contains("health-connecting"),
            "a node still joining is shown as connecting — got:\n{html}"
        );
        assert!(
            !html.contains("Firewall likely blocking"),
            "gateway-only within the joining grace is not a firewall diagnosis — got:\n{html}"
        );
        assert!(
            !html.contains("health-degraded") && !html.contains("Only connected to gateways"),
            "no degraded banner while still joining — got:\n{html}"
        );

        // Once it has persisted, the warning is real and must still appear.
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.gateway_only_persisting = true;
        snap.health = HealthLevel::Degraded;
        let html = build_status_card(&Some(snap));
        assert!(
            html.contains("Firewall likely blocking")
                && html.contains("Only connected to gateways"),
            "a persisting gateway-only state must still warn — got:\n{html}"
        );
    }

    /// One failed hole-punch is not a blocked port. Single attempts fail
    /// routinely; the verdict needs a sample.
    #[test]
    fn nat_line_gives_no_verdict_on_a_handful_of_attempts() {
        use crate::node::network_status::NAT_MIN_ATTEMPTS_FOR_VERDICT;
        let card = |attempts: u32| {
            let mut snap = base_snapshot();
            snap.open_connections = 2;
            snap.health = HealthLevel::Healthy;
            snap.nat_stats.attempts = attempts;
            snap.nat_stats.successes = 0;
            snap.nat_stats.recent_attempts = attempts;
            snap.nat_stats.recent_successes = 0;
            let snap = Some(snap);
            build_status_card(&snap) + &build_counters_card(&snap)
        };

        for attempts in [1, NAT_MIN_ATTEMPTS_FOR_VERDICT - 1] {
            let html = card(attempts);
            assert!(
                html.contains(&format!("0/{attempts} successful")),
                "the counts are facts and must still be shown — got:\n{html}"
            );
            for alarm in ["nat-fail", "Port may be blocked", "nat-advice"] {
                assert!(
                    !html.contains(alarm),
                    "{attempts} failed attempt(s) must not render {alarm:?} — got:\n{html}"
                );
            }
        }

        let html = card(NAT_MIN_ATTEMPTS_FOR_VERDICT);
        for alarm in ["nat-fail", "Port may be blocked", "nat-advice"] {
            assert!(
                html.contains(alarm),
                "every attempt failing over a real sample must still render {alarm:?} — got:\n{html}"
            );
        }
    }

    /// The favicon's dark red is the NAT-specific "blocked" verdict, so it
    /// shares the verdict's sample floor.
    ///
    /// What this does NOT change, deliberately: a NAT failure recorded while
    /// the node has no connections also lands in `failures`, and with zero
    /// connections any failure still drives the plain-red favicon and the
    /// warning title. That is the existing "cannot connect and here is why"
    /// path, not a verdict on the port, so the fixture includes the failure
    /// entry production would have alongside the NAT count.
    #[test]
    fn favicon_gives_no_nat_verdict_on_one_attempt() {
        let one_failed_attempt = || {
            let mut snap = base_snapshot();
            snap.nat_stats.attempts = 1;
            snap.nat_stats.successes = 0;
            snap.failures.push(FailureSnapshot {
                address: "1.2.3.4:1234".parse::<SocketAddr>().unwrap(),
                reason_html: "NAT traversal failed".to_string(),
            });
            snap
        };
        let uri = build_favicon_data_uri(&Some(one_failed_attempt()));
        assert!(
            !uri.contains("%238b0000"),
            "one failed NAT attempt must not be the dark-red 'blocked' verdict — got: {uri}"
        );
        assert!(
            uri.contains("%23f44336"),
            "with no connections, the recorded failure still shows as a failure — got: {uri}"
        );
        assert_eq!(
            build_dashboard_title(&Some(one_failed_attempt())),
            "\u{26A0} Dashboard",
            "with no connections, a recorded failure still warns in the title"
        );

        // Once connected, neither a single failed attempt nor its failure
        // entry colours anything.
        let mut snap = one_failed_attempt();
        snap.open_connections = 2;
        let uri = build_favicon_data_uri(&Some(snap));
        assert!(
            uri.contains("%230abab5"),
            "connected wins over a single failed NAT attempt — got: {uri}"
        );
    }

    /// The declarations of one top-level rule in the dashboard stylesheet.
    /// Anchored at the start of a line so a selector that merely CONTAINS
    /// `selector` (`[data-theme='light'] .op-fail`) is not mistaken for it, and
    /// a missing rule fails loudly rather than matching something else.
    fn css_rule(selector: &str) -> &'static str {
        let css = include_str!("home_page/assets/style.css");
        let open = format!("\n{selector} {{");
        let start = css
            .find(&open)
            .unwrap_or_else(|| panic!("style.css has no top-level `{selector}` rule"))
            + open.len();
        let len = css[start..].find('}').expect("rule is closed");
        &css[start..start + len]
    }

    /// Colours the dashboard uses to mean "something is wrong".
    const ALARM_COLOURS: [&str; 10] = [
        "#f87171",
        "#dc2626",
        "#ff6b6b",
        "#b3261e",
        "#ff8a3d",
        "--danger",
        "--warn",
        "--fn-danger",
        "--fn-warning",
        "--dash-caution",
    ];

    /// The operations card's failure count is mostly requests the network
    /// could not route, is non-zero on every healthy node, and rendered a red
    /// "0" on a node with none. The cross identifies it; red mis-describes it.
    #[test]
    fn operation_failure_count_is_not_styled_as_an_alarm() {
        let rule = css_rule(".op-fail");
        for colour in ALARM_COLOURS {
            assert!(
                !rule.contains(colour),
                "`.op-fail` must not use alarm colour {colour} — rule:\n{rule}"
            );
        }
        let css = include_str!("home_page/assets/style.css");
        assert!(
            !css.contains("[data-theme='light'] .op-fail"),
            "no per-theme override may put the alarm colour back on `.op-fail`"
        );
    }

    /// "Next to evict" marks a position in an ordering and is present on any
    /// node hosting anything, including one far under budget.
    #[test]
    fn next_to_evict_badge_is_not_styled_as_an_alarm() {
        let rule = css_rule(".hz-next");
        for colour in ALARM_COLOURS {
            assert!(
                !rule.contains(colour),
                "`.hz-next` must not use alarm colour {colour} — rule:\n{rule}"
            );
        }
    }

    /// Every asset a dashboard page references must be one the asset route
    /// actually serves, or the page silently falls back (system font, broken
    /// logo) with nothing failing. Also pins that nothing else is served.
    #[test]
    fn dashboard_asset_route_serves_exactly_what_pages_reference() {
        let sources = [
            include_str!("home_page/assets/style.css"),
            include_str!("home_page/assets/home.html"),
            include_str!("home_page/assets/peer.html"),
            include_str!("home_page/assets/routing.html"),
            include_str!("home_page/assets/contract.html"),
            include_str!("home_page/assets/peer_not_found.html"),
            include_str!("home_page/assets/contract_not_found.html"),
            include_str!("errors/assets/connecting.html"),
        ];
        let mut referenced = std::collections::BTreeSet::new();
        for src in sources {
            for part in src.split("/dashboard-assets/").skip(1) {
                let name: String = part
                    .chars()
                    .take_while(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '-' | '_'))
                    .collect();
                // A bare mention in prose ("served by /dashboard-assets/")
                // names no file; only an actual filename is a reference.
                if !name.is_empty() {
                    referenced.insert(name);
                }
            }
        }
        assert!(
            referenced.contains("inter-latin.woff2")
                && referenced.contains("ibm-plex-mono-400-latin.woff2")
                && referenced.contains("freenet-logo.svg"),
            "pages should reference the self-hosted font and logo, got {referenced:?}"
        );
        for name in &referenced {
            assert!(
                dashboard_asset_bytes(name).is_some(),
                "a page references /dashboard-assets/{name}, which the route does not serve"
            );
        }
        for bad in [
            "",
            "../Cargo.toml",
            "style.css",
            "OFL-Inter.txt",
            "freenet-logo.svg/",
        ] {
            assert!(
                dashboard_asset_bytes(bad).is_none(),
                "{bad:?} must not be served"
            );
        }
        for src in sources {
            assert!(
                !src.contains("https://freenet.org/freenet_logo.svg"),
                "the dashboard must not hotlink the logo"
            );
        }
    }

    // ─── Long-table filter controls ────────────────────────────────
    //
    // SCOPE WARNING: these tests assert the emitted MARKUP only. They do not
    // execute `dashboard.js`, have no DOM, and cannot tell you whether the
    // filter actually filters, whether the collapse collapses, or whether
    // either survives the 5s `<main>` swap. A green run here is compatible
    // with the feature being completely broken in a browser. The behaviour is
    // covered by driving a real node with Playwright; see the PR.

    // ─── GET success rate (#5370) ───────────────────────────────────────

    /// The banner must not call the node healthy.
    ///
    /// It did, on four connectivity inputs that say nothing about whether the
    /// node can serve reads: four live v0.2.128 peers displayed "Node is
    /// healthy" while answering between 1.3% and 89% of their GETs. A verdict
    /// is an assertion, and unsupported assertions are what this page keeps
    /// getting wrong. The connection COUNT is a fact and stays.
    #[test]
    fn status_card_states_connections_instead_of_declaring_health() {
        let mut snap = base_snapshot();
        snap.open_connections = 5;
        snap.health = crate::node::network_status::HealthLevel::Healthy;
        let html = build_status_card(&Some(snap));

        assert!(
            !html.contains("is healthy"),
            "the banner must not declare the node healthy — got:\n{html}"
        );
        assert!(
            html.contains("Connected to 5 peers"),
            "the connection count is a fact and must survive — got:\n{html}"
        );
    }

    /// A percentage over a handful of requests is theatre.
    ///
    /// Peers issue only a few GETs an hour, so a fresh node sits at a tiny
    /// denominator for a long time. At two requests one outcome moves the
    /// figure fifty points, which looks like a measurement and is not.
    #[test]
    fn get_success_rate_refuses_to_rate_a_tiny_sample() {
        let mut snap = base_snapshot();
        snap.open_connections = 3;
        snap.health = crate::node::network_status::HealthLevel::Healthy;
        snap.elapsed_secs = 600;
        snap.op_stats.gets = (1, 1);
        let html = build_status_card(&Some(snap));

        assert!(
            html.contains("too few to rate"),
            "a 2-request sample must not be rendered as a percentage — \
             got:\n{html}"
        );
        assert!(
            !html.contains("50%"),
            "and specifically not as 50% — got:\n{html}"
        );
        assert!(
            html.contains("1 of 2"),
            "the counts are still worth showing — got:\n{html}"
        );
        assert!(
            html.contains("does not by itself"),
            "the caveat must appear even when there is no rate to qualify — \
             got:\n{html}"
        );
    }

    /// The number the whole change exists to surface.
    ///
    /// The production gateway in #5370 answered 2 of 153 GETs and displayed
    /// "Node is healthy". It must now read 1%.
    #[test]
    fn get_success_rate_reports_the_measured_share() {
        let mut snap = base_snapshot();
        snap.open_connections = 12;
        snap.health = crate::node::network_status::HealthLevel::Healthy;
        snap.elapsed_secs = 3600 * 5;
        snap.op_stats.gets = (2, 151);
        let html = build_status_card(&Some(snap));

        assert!(
            html.contains("1% answered"),
            "2 of 153 is 1% and must be shown as such — got:\n{html}"
        );
        assert!(
            html.contains("2 of 153"),
            "the sample size must accompany the percentage, so the reader can \
             tell 1% of 153 from 1% of 3 — got:\n{html}"
        );
        assert!(
            html.contains("since start"),
            "the figure is lifetime, not a recent window, and must say so — \
             got:\n{html}"
        );
    }

    /// Rounding must never assert something that did not happen.
    ///
    /// `{:.0}` alone renders 199/200 as "100%" and 1/200 as "0%". Both are
    /// false in the way this panel exists to prevent: "100% answered" when a
    /// request failed is the same unearned absolute as "Node is healthy" was,
    /// and an operator who reads 100% stops looking.
    ///
    /// 100% and 0% are therefore reserved for the cases that earn them, and
    /// the bands beside them say which side of the boundary they are on
    /// instead of rounding across it.
    #[test]
    fn answered_share_never_rounds_across_an_absolute() {
        let render = |ok: u32, total: u32| {
            let mut snap = base_snapshot();
            snap.open_connections = 4;
            snap.health = crate::node::network_status::HealthLevel::Healthy;
            snap.elapsed_secs = 3600;
            snap.op_stats.gets = (ok, total - ok);
            build_status_card(&Some(snap))
        };

        // A single failure must not render as a perfect score.
        let near_perfect = render(199, 200);
        assert!(
            near_perfect.contains("&gt;99% answered") || near_perfect.contains(">99% answered"),
            "199 of 200 must not claim 100% — got:\n{near_perfect}"
        );
        assert!(
            !near_perfect.contains("100% answered"),
            "199 of 200 rounds to 100 and must be caught — got:\n{near_perfect}"
        );

        // A single success must not render as total failure.
        let near_zero = render(1, 200);
        assert!(
            near_zero.contains("&lt;1% answered") || near_zero.contains("<1% answered"),
            "1 of 200 must not claim 0% — got:\n{near_zero}"
        );

        // The absolutes are still available when genuinely earned.
        let perfect = render(50, 50);
        assert!(
            perfect.contains("100% answered"),
            "50 of 50 really is 100% — got:\n{perfect}"
        );
        let zero = render(0, 50);
        assert!(
            zero.contains("0% answered"),
            "0 of 50 really is 0% — got:\n{zero}"
        );

        // Exactly at MIN_SAMPLE. The gate is `total < MIN_SAMPLE`, so 20 must
        // take the rate branch — the one boundary value the other cases do not
        // pin, and an off-by-one here would silently withhold the number from
        // every node sitting at the threshold.
        let at_min = render(10, 20);
        assert!(
            at_min.contains("50% answered"),
            "20 requests is exactly the minimum sample, so it must be rated — \
             got:\n{at_min}"
        );
        assert!(
            !at_min.contains("too few to rate"),
            "and must not be refused — got:\n{at_min}"
        );
        let below_min = render(9, 19);
        assert!(
            below_min.contains("too few to rate"),
            "19 requests is below the minimum and must be refused — \
             got:\n{below_min}"
        );

        // And an ordinary value is unaffected: the 1.3% gateway from #5370.
        let gateway = render(2, 153);
        assert!(
            gateway.contains("1% answered"),
            "2 of 153 is 1.3%, which rounds honestly to 1% — got:\n{gateway}"
        );
    }

    /// The caveat must be UNCONDITIONAL, at every rate.
    ///
    /// An unanswered GET is frequently the network failing to route rather
    /// than this node failing to serve — dead-ends dominate the not-found
    /// mode. Without the caveat, "GET requests 1% answered" invites the
    /// operator to conclude their own node is broken and report it, and the
    /// support burden would be built out of our own phrasing.
    ///
    /// Showing it only when the number looks bad would be a threshold in
    /// disguise, and picking that threshold is precisely the judgement this
    /// panel exists to avoid. So it is pinned at a healthy rate too: if a
    /// future change makes it conditional, this fails.
    #[test]
    fn get_success_caveat_is_shown_at_every_rate() {
        // Includes the total == 0 branch. Review noted it was the one case
        // the caveat's own test never exercised — and it is the state a
        // freshly-started node sits in, so it is the branch most operators
        // see first.
        for (ok, failed, label) in [
            (2u32, 151u32, "very low"),
            (150, 3, "very high"),
            (0, 0, "no requests yet"),
        ] {
            let mut snap = base_snapshot();
            snap.open_connections = 6;
            snap.health = crate::node::network_status::HealthLevel::Healthy;
            snap.elapsed_secs = 3600 * 4;
            snap.op_stats.gets = (ok, failed);
            let html = build_status_card(&Some(snap));
            assert!(
                html.contains("could not route"),
                "the caveat must appear at a {label} rate too, or it becomes a \
                 threshold in disguise — got:\n{html}"
            );
        }
    }

    /// The rate must not be styled as a verdict.
    ///
    /// Colouring it green or red would reintroduce through CSS exactly the
    /// judgement the change removed from the markup — and the threshold for
    /// that colour is the number nobody could justify picking, which is why
    /// the verdict went in the first place.
    #[test]
    fn get_success_rate_carries_no_pass_fail_styling() {
        let mut snap = base_snapshot();
        snap.open_connections = 4;
        snap.health = crate::node::network_status::HealthLevel::Healthy;
        snap.elapsed_secs = 3600;
        snap.op_stats.gets = (10, 90);
        let html = build_status_card(&Some(snap));

        let line_start = html
            .find("get-success-rate")
            .expect("the rate line must be rendered");
        let line = &html[line_start..html[line_start..].find("</p>").unwrap() + line_start];
        for verdict_class in [
            "health-good",
            "health-trouble",
            "health-degraded",
            "op-ok",
            "op-fail",
        ] {
            assert!(
                !line.contains(verdict_class),
                "the rate line must not carry the pass/fail class \
                 `{verdict_class}` — got:\n{line}"
            );
        }
    }

    // ─── Contract detail page (#5369) ───────────────────────────────────

    /// A key that reaches this page came straight out of a URL path, so it is
    /// attacker-controlled text rendered into HTML.
    ///
    /// The not-found branch is the dangerous one: it echoes the key back
    /// verbatim to say what was not found, and it is reachable by ANYONE who
    /// can load the page with any path at all — no node state required. An
    /// unescaped echo there is a reflected-XSS hole on the operator's own
    /// dashboard, which is the origin that also serves every locally-hosted
    /// app.
    #[test]
    fn contract_detail_escapes_a_key_from_the_url() {
        let payload = "<script>alert(1)</script>";
        let html = contract_detail_html_from(&None, payload, false, None);
        assert!(
            !html.contains("<script>alert(1)"),
            "an unescaped key from the URL is reflected XSS — got:\n{html}"
        );
        assert!(
            html.contains("&lt;script&gt;alert(1)"),
            "the key should still be shown, escaped, so the operator can see \
             what was not found — got:\n{html}"
        );
    }

    /// Absence on this node is not absence from the network, and the page must
    /// not imply otherwise.
    ///
    /// A node holds what demand routed to it; it has no directory and cannot
    /// know whether a contract exists elsewhere. "Not found" phrased as a
    /// global fact would be the same class of falsehood as the eviction card
    /// describing a ranking the code does not implement.
    #[test]
    fn contract_not_found_is_scoped_to_this_node() {
        let html = contract_detail_html_from(&None, "NOSUCHCONTRACTKEY", false, None);
        assert!(
            html.contains("Contract Not Found"),
            "expected the not-found page — got:\n{html}"
        );
        assert!(
            html.contains("THIS node"),
            "the page must scope its claim to this node rather than implying \
             the contract is absent from the network — got:\n{html}"
        );
    }

    /// `ContractKey::to_string()` and `ContractKey::id().to_string()` produce
    /// the SAME string, and this pins it against a real key rather than a
    /// fixture that assumes it.
    ///
    /// This exists because the opposite belief is written down in this
    /// codebase and has now misled three separate readers. The rustdoc on
    /// `ContractSnapshot::instance_id` says it is "Distinct from `key_full`
    /// which carries the full ContractKey encoding (instance id + parameters /
    /// code-hash bookkeeping)". That is wrong: `impl Display for ContractKey`
    /// delegates to `self.instance`, and `id()` returns `&self.instance`, so
    /// the code-hash half never reaches either string.
    ///
    /// The consequences of believing otherwise are concrete. Two reviews of
    /// the contract detail page independently reported a blocking bug — that a
    /// hosted-only contract cannot be joined to governance, because
    /// `HostedContractEntry` carries no `instance_id` field — and I acted on it
    /// once, adding a "cannot be cross-referenced" branch for a case that does
    /// not exist. The join works precisely because these two strings are the
    /// same.
    ///
    /// If a future stdlib gives `ContractKey` a Display that includes the code
    /// hash, this fails, and the detail page's governance lookup genuinely
    /// does need the separate id.
    #[test]
    fn contract_key_display_equals_its_instance_id() {
        use freenet_stdlib::prelude::{CodeHash, ContractInstanceId, ContractKey};

        let key = ContractKey::from_id_and_code(
            ContractInstanceId::new([7u8; 32]),
            CodeHash::new([9u8; 32]),
        );
        assert_eq!(
            key.to_string(),
            key.id().to_string(),
            "the dashboard joins hosting/subscription records (keyed by \
             key.to_string()) against governance records (keyed by \
             key.id().to_string()); if these ever diverge the contract detail \
             page silently stops finding governance data"
        );
    }

    /// The subscribed path — the one the page exists for — rendered end to
    /// end.
    ///
    /// Every other test here drives `subscribed == None` (no snapshot, an
    /// unknown key, or a hosted-only contract), so the Subscription card's
    /// actual logic was unexercised: the freshness pill, the in-use flag, the
    /// never-vs-ago branch on `last_updated_secs`, and the Identity card's
    /// instance-id row, which only renders when a subscription supplies one.
    /// Review caught that the primary lookup path had no coverage while four
    /// secondary paths did.
    #[test]
    fn contract_detail_renders_the_subscribed_path() {
        use crate::node::network_status::ContractSnapshot;

        // Slice to the Subscription card before asserting. The page embeds the
        // whole stylesheet inline, so `html.contains("fresh-ok")` is true of
        // every render — the CSS defines `.fresh-ok` whether or not the pill
        // is emitted. The first version of this test asserted against the full
        // document and passed vacuously on the positive case; only the
        // negative case ("stale must NOT contain fresh-ok") exposed it.
        fn subscription_panel(html: &str) -> String {
            let start = html
                .find("<h2>Subscription</h2>")
                .expect("the Subscription card must be rendered");
            let end = html[start..]
                .find("<h2>Hosting</h2>")
                .map(|i| start + i)
                .unwrap_or(html.len());
            html[start..end].to_string()
        }

        let base = |is_fresh: bool, in_use: bool, last: Option<u64>| {
            let mut snap = base_snapshot();
            snap.open_connections = 3;
            snap.contracts = vec![ContractSnapshot {
                key_short: "SUBB...".to_string(),
                key_full: "SUBBED1".to_string(),
                instance_id: "SUBBED1".to_string(),
                subscribed_secs: 3600,
                last_updated_secs: last,
                is_receiving_updates: is_fresh,
                in_use,
            }];
            contract_detail_html_from(&Some(snap), "SUBBED1", false, None)
        };

        // Fresh, in use, updated recently.
        let fresh_html = base(true, true, Some(30));
        let fresh = subscription_panel(&fresh_html);
        assert!(
            fresh.contains("fresh-ok") && fresh.contains("receiving updates"),
            "a contract in the update mesh must show the fresh pill — \
             got:\n{fresh}"
        );
        assert!(
            fresh.contains("30s ago"),
            "a known last-update time must be rendered as an age — got:\n{fresh}"
        );
        assert!(
            fresh_html.contains("Instance id"),
            "the instance-id row renders only when a subscription supplies \
             one, and this is that case — got:\n{fresh}"
        );

        // Not receiving updates, not pinned by demand, never updated.
        let stale_html = base(false, false, None);
        let stale = subscription_panel(&stale_html);
        assert!(
            stale.contains("fresh-stale") && stale.contains("not receiving updates"),
            "a contract outside the update mesh must NOT show as fresh — \
             serving a stale copy is the failure invariant 1 forbids, so the \
             page must not imply freshness it does not have. got:\n{stale}"
        );
        assert!(
            stale.contains("never"),
            "an absent last-update must read as 'never', not as an age of \
             zero — got:\n{stale}"
        );
        // The two states must be distinguishable, or the pill is decoration.
        assert!(
            fresh.contains("fresh-ok") && !stale.contains("fresh-ok"),
            "the freshness pill must differ between the two states"
        );
    }

    /// The hosting panel must NOT imply it is showing the eviction ranking.
    ///
    /// Invariant 3 ranks by local subscriptions, then downstream subscribers,
    /// then recency. Only recency is in the snapshot; the two counts that
    /// OUTRANK it are computed during the sweep and are unavailable here. A
    /// panel that showed recency alone, unqualified, would read as "this is
    /// why the contract is kept" — which is exactly the falsehood PR #5371
    /// removed from the eviction card, reintroduced on a new page.
    #[test]
    fn contract_detail_says_the_eviction_ranking_is_not_shown() {
        let mut snap = base_snapshot();
        snap.open_connections = 2;
        snap.hosting.contracts = vec![crate::node::network_status::HostedContractEntry {
            key_full: "TESTKEY1".to_string(),
            key_short: "TESTKEY1".to_string(),
            size_bytes: 4096,
            read_count: 3,
            recency_seq: 42,
            eviction_eligible: true,
        }];
        let html = contract_detail_html_from(&Some(snap), "TESTKEY1", false, None);
        assert!(
            html.contains("not shown"),
            "the hosting panel must say the ranking keys are missing — \
             got:\n{html}"
        );
        assert!(
            html.contains("5372"),
            "and point at the issue tracking them, so the gap is followable \
             rather than a dead end — got:\n{html}"
        );
    }

    // ─── Merge-law card (#5397) ──────────────────────────────────────────

    /// Extracts the Merge laws card. The whole stylesheet is inlined into
    /// every render, so a bare `html.contains("fresh-ok")` is true whether or
    /// not this card actually used that class — see `subscription_panel`
    /// above, which exists for the identical reason.
    fn merge_panel(html: &str) -> String {
        let start = html
            .find("<h2>Merge laws</h2>")
            .expect("the Merge laws card must be rendered");
        let end = html[start..]
            .find("<h2>Governance</h2>")
            .map(|i| start + i)
            .unwrap_or(html.len());
        html[start..end].to_string()
    }

    /// One checked-contract record, the shape `conformance::status` stores.
    ///
    /// Built through `CheckedContract::new` + `note_finding`, the only route
    /// production has and — since `findings` became private — the only route
    /// anything has. A struct literal here would let a test construct a record
    /// production could not, which is precisely what hid `record`'s
    /// un-deduplicating insert arm.
    ///
    /// Note what `note_finding` does to `findings` on the way in: it inserts at the
    /// FRONT and drops a property already present. So the record comes back with the
    /// list reversed and any duplicate property gone — the signature reads like "these
    /// findings, in this order" and it is not. Today's callers assert presence, not
    /// order; do not write an order-dependent assertion against this helper without
    /// reading that.
    fn checked_record(
        contract: freenet_stdlib::prelude::ContractInstanceId,
        verdicts: usize,
        inconclusive: usize,
        findings: Vec<MergeFinding>,
    ) -> CheckedContract {
        // The timestamp is overwritten by `record` with the tick's publish time,
        // exactly as `status::checked_contracts` does in production.
        let mut record = CheckedContract::new(
            contract,
            verdicts,
            inconclusive,
            tokio::time::Instant::now(),
        );
        for finding in findings {
            record.note_finding(finding);
        }
        record
    }

    /// What the page reads: one contract's record plus the node-wide numbers.
    ///
    /// Goes through `MergeCheckStatus::view_for`, the same call the wrapper
    /// makes, rather than building a `MergeCheckView` by hand — a hand-built
    /// view would let a test assert about a record the real lookup would never
    /// have returned.
    fn merge_view(
        status: &MergeCheckStatus,
        contract: &freenet_stdlib::prelude::ContractInstanceId,
    ) -> MergeCheckView {
        status.view_for(Some(contract), tokio::time::Instant::now())
    }

    /// Text with the markup stripped, so "no digit in the visible content"
    /// assertions aren't defeated by the `2` in every `<h2>` tag.
    fn visible_text(html: &str) -> String {
        let mut out = String::new();
        let mut in_tag = false;
        for c in html.chars() {
            match c {
                '<' => in_tag = true,
                '>' => in_tag = false,
                _ if !in_tag => out.push(c),
                _ => {}
            }
        }
        out
    }

    /// A hosted-only contract: the cheapest fixture that reaches any card at
    /// all. A key with no subscription, hosting, or governance record
    /// short-circuits to the "not found" page before the Merge laws card (or
    /// any other card) ever renders.
    fn hosted_snap(key: &str) -> NetworkStatusSnapshot {
        let mut snap = base_snapshot();
        snap.open_connections = 2;
        snap.hosting.contracts = vec![crate::node::network_status::HostedContractEntry {
            key_full: key.to_string(),
            key_short: key.to_string(),
            size_bytes: 1024,
            read_count: 0,
            recency_seq: 0,
            eviction_eligible: true,
        }];
        snap
    }

    /// State 1: merge-law checking is not running on this node at all.
    ///
    /// Must say so plainly, and must render NO count at all — not even a
    /// zero. A rendered "0" here would read as "0 violations found", which is
    /// indistinguishable from a clean bill of health and is exactly the
    /// conflation `conformance::status`'s module doc exists to prevent.
    #[test]
    fn merge_card_reports_checking_disabled_with_no_digits() {
        use freenet_stdlib::prelude::ContractInstanceId;

        let key = ContractInstanceId::new([1u8; 32]).to_string();
        let snap = hosted_snap(&key);
        let html = contract_detail_html_from(&Some(snap), &key, false, None);
        let panel = merge_panel(&html);
        assert!(
            panel.to_ascii_lowercase().contains("not enabled"),
            "must say plainly that checking is off — got:\n{panel}"
        );
        assert!(
            panel.to_ascii_lowercase().contains("default"),
            "must say this is the default state, not a fault — got:\n{panel}"
        );
        assert!(
            !visible_text(&panel).chars().any(|c| c.is_ascii_digit()),
            "no digit may appear in the VISIBLE text when checking is off — \
             a rendered count (even a zero) would read as a clean result \
             rather than as unmeasured. got:\n{panel}"
        );
    }

    /// State 2a: checking is running, but this contract falls outside the
    /// bounded recently-checked window.
    ///
    /// Must NOT be read as clean — the window is bounded, so absence here is
    /// absence of knowledge, not a clean bill of health.
    #[test]
    fn merge_card_reports_not_recently_checked_as_unknown_not_clean() {
        use freenet_stdlib::prelude::ContractInstanceId;

        let key_id = ContractInstanceId::new([2u8; 32]);
        let key = key_id.to_string();
        // A DIFFERENT contract was checked; this one was not.
        let other = ContractInstanceId::new([9u8; 32]);
        let mut status = MergeCheckStatus::default();
        status.record(
            [checked_record(other, 5, 0, vec![])],
            1,
            0,
            tokio::time::Instant::now(),
        );

        let snap = hosted_snap(&key);
        let view = merge_view(&status, &key_id);
        let html = contract_detail_html_from(&Some(snap), &key, true, Some(&view));
        let panel = merge_panel(&html);
        assert!(
            panel.contains("has not been checked recently"),
            "must say the contract fell outside the checked window — \
             got:\n{panel}"
        );
        assert!(
            !panel
                .to_ascii_lowercase()
                .contains("no merge-law violation"),
            "must not claim a clean result for a contract the checker never \
             looked at — got:\n{panel}"
        );
    }

    /// State 2b: checking is running, but has not published its first tick
    /// yet (`snapshot()` is still `None`).
    ///
    /// This must render the same "not checked recently" message as 2a, not
    /// "not enabled" — the checker IS on, it simply has nothing to report
    /// yet. Conflating this with "off" would misreport a starting node as one
    /// with checking disabled.
    #[test]
    fn merge_card_reports_not_checked_before_first_publish() {
        use freenet_stdlib::prelude::ContractInstanceId;

        let key = ContractInstanceId::new([3u8; 32]).to_string();
        let snap = hosted_snap(&key);
        let html = contract_detail_html_from(&Some(snap), &key, true, None);
        let panel = merge_panel(&html);
        assert!(
            panel.contains("has not been checked recently"),
            "before the first tick publishes, the honest answer is 'on, \
             nothing established yet', which must read the same as the \
             bounded-window case above — got:\n{panel}"
        );
        assert!(
            !panel.to_ascii_lowercase().contains("not enabled"),
            "must not be conflated with checking being off — got:\n{panel}"
        );
    }

    /// State 3: checked, no findings for this contract.
    ///
    /// Must say plainly that no violation was found AND show how many cases
    /// ran, so the reader can judge whether a clean result reflects a
    /// meaningful sample or barely having looked.
    #[test]
    fn merge_card_reports_clean_result_with_case_count() {
        use freenet_stdlib::prelude::ContractInstanceId;

        let key_id = ContractInstanceId::new([4u8; 32]);
        let key = key_id.to_string();
        let mut status = MergeCheckStatus::default();
        status.record(
            [checked_record(key_id, 250, 4, vec![])],
            1,
            0,
            tokio::time::Instant::now(),
        );

        let snap = hosted_snap(&key);
        let view = merge_view(&status, &key_id);
        let html = contract_detail_html_from(&Some(snap), &key, true, Some(&view));
        let panel = merge_panel(&html);
        assert!(
            panel
                .to_ascii_lowercase()
                .contains("no merge-law violation"),
            "a clean, checked contract must say so plainly — got:\n{panel}"
        );
        assert!(
            panel.contains("250 reached a verdict"),
            "must show how many of THIS contract's cases reached a verdict, so a \
             clean result can be judged for how meaningful it is — got:\n{panel}"
        );
        assert!(
            panel.contains("4 inconclusive"),
            "must show this contract's inconclusive count too: a contract with one \
             verdict and 199 inconclusive cases must not render like one with 200 \
             verdicts — got:\n{panel}"
        );
        assert!(
            !panel
                .to_ascii_lowercase()
                .contains("could not reach a verdict"),
            "the fleet-wide unjudged note must NOT appear when the count is \
             zero — got:\n{panel}"
        );
    }

    /// #6044: "no violation found" is a statement about the cases that ran. The card
    /// says what the probes left out, and when states were too large to check it says
    /// the result does not cover them.
    #[test]
    fn a_clean_card_says_what_the_probes_left_out() {
        use crate::conformance::shadow::ProbeSkips;
        let id = freenet_stdlib::prelude::ContractInstanceId::new([0x42; 32]);
        let panel = |skips: ProbeSkips, refused: u64| {
            let mut record = checked_record(id, 5, 0, Vec::new());
            record.skips = skips;
            record.refused_too_large = refused;
            let mut status = MergeCheckStatus::default();
            status.record([record], 1, 0, tokio::time::Instant::now());
            let view = merge_view(&status, &id);
            merge_panel(&contract_detail_html_from(
                &None,
                &id.to_string(),
                true,
                Some(&view),
            ))
        };
        let caveat = "does not cover its largest states";

        let oversized = panel(
            ProbeSkips {
                oversized: 7,
                budget_cut: 8,
                not_sampled: 9,
            },
            0,
        );
        assert!(
            oversized
                .contains("7 over the size limit, 8 past the per-probe case cap, 9 not sampled"),
            "{oversized}"
        );
        assert!(oversized.contains(caveat), "{oversized}");

        let refused = panel(ProbeSkips::default(), 4);
        assert!(
            refused.contains("States too large to sample</div><div class=\"info-value\">4<"),
            "{refused}"
        );
        assert!(refused.contains(caveat), "{refused}");

        let capped = panel(
            ProbeSkips {
                oversized: 0,
                budget_cut: 8,
                not_sampled: 9,
            },
            0,
        );
        assert!(capped.contains("8 past the per-probe case cap"), "{capped}");
        assert!(
            !capped.contains(caveat),
            "the case cap is routine, so it gets the count and not the warning: {capped}"
        );

        let nothing = panel(ProbeSkips::default(), 0);
        assert!(!nothing.contains("Cases left out"), "{nothing}");
        assert!(!nothing.contains(caveat), "{nothing}");
    }

    /// #6044: the node-wide counts from the last tick reach the card, whether or not
    /// this contract's own record shows anything left out.
    #[test]
    fn the_card_carries_the_last_ticks_skip_counts() {
        use crate::conformance::{shadow::ProbeSkips, status::TickSkips};
        let id = freenet_stdlib::prelude::ContractInstanceId::new([0x43; 32]);
        let mut status = MergeCheckStatus::default();
        status.record(
            [checked_record(id, 5, 0, Vec::new())],
            1,
            0,
            tokio::time::Instant::now(),
        );
        status.skipped_last_tick = TickSkips {
            skips: ProbeSkips {
                oversized: 11,
                budget_cut: 12,
                not_sampled: 13,
            },
            refused_too_large: 14,
            probed_all_oversized: 15,
        };
        let view = merge_view(&status, &id);
        let html = contract_detail_html_from(&None, &id.to_string(), true, Some(&view));
        let panel = merge_panel(&html);
        for expected in [
            "probes left out 11 case(s) over the size limit",
            "12 past the per-probe case cap",
            "13 that sampling never offered",
            "refused 14 state(s) as too large",
            "15 probe(s) ran nothing",
        ] {
            assert!(panel.contains(expected), "missing {expected:?}: {panel}");
        }

        // Only the running refusal total is non-zero: the card says so and does not
        // print a string of zero counts, and does not claim a per-tick figure.
        status.skipped_last_tick = TickSkips {
            refused_too_large: 6,
            ..Default::default()
        };
        let panel = merge_panel(&contract_detail_html_from(
            &None,
            &id.to_string(),
            true,
            Some(&merge_view(&status, &id)),
        ));
        assert!(
            panel.contains("Since capture began the sampler has refused 6 state(s)"),
            "{panel}"
        );
        for zero in [
            "0 case(s)",
            "0 past",
            "0 that",
            "probes left out",
            "probe(s) ran nothing",
        ] {
            assert!(
                !panel.contains(zero),
                "{zero:?} rendered for a zero count: {panel}"
            );
        }

        status.skipped_last_tick = TickSkips::default();
        let html = contract_detail_html_from(
            &None,
            &id.to_string(),
            true,
            Some(&merge_view(&status, &id)),
        );
        assert!(
            !merge_panel(&html).contains("probes left out"),
            "{}",
            merge_panel(&html)
        );
    }

    /// #6044: a contract with NO record of its own still gets the node-wide note,
    /// which is built before the no-record early return.
    #[test]
    fn a_card_without_a_record_still_carries_the_tick_skip_counts() {
        use crate::conformance::{shadow::ProbeSkips, status::TickSkips};
        let key_id = freenet_stdlib::prelude::ContractInstanceId::new([0x44; 32]);
        let key = key_id.to_string();
        let other = freenet_stdlib::prelude::ContractInstanceId::new([0x45; 32]);
        let mut status = MergeCheckStatus::default();
        status.record(
            [checked_record(other, 5, 0, Vec::new())],
            1,
            0,
            tokio::time::Instant::now(),
        );
        status.skipped_last_tick = TickSkips {
            skips: ProbeSkips {
                oversized: 21,
                budget_cut: 0,
                not_sampled: 0,
            },
            ..Default::default()
        };
        let view = merge_view(&status, &key_id);
        assert!(
            view.contract.is_none(),
            "fixture: this contract has a record"
        );
        let html = contract_detail_html_from(&Some(hosted_snap(&key)), &key, true, Some(&view));
        let panel = merge_panel(&html);
        assert!(panel.contains("has not been checked recently"), "{panel}");
        assert!(panel.contains("21 case(s) over the size limit"), "{panel}");
    }

    /// A converging idempotence finding must not read the same as a
    /// non-convergent one.
    ///
    /// Severity cannot separate them — since #5462 both are `Severity::Violation`,
    /// deliberately — so the panel has to read `settling`. For a whole review round
    /// `MergeFinding` carried that field while the only code that tells an operator
    /// what a row means ignored it, and the field's own rustdoc said to consult it.
    /// A test asserting the field is populated would have passed throughout; this
    /// asserts what the operator actually sees.
    #[test]
    fn the_panel_separates_a_settling_finding_from_a_non_convergent_one() {
        use crate::conformance::property::IdempotenceSettling;
        use freenet_stdlib::prelude::ContractInstanceId;

        let rendered = |settling| {
            let key_id = ContractInstanceId::new([7u8; 32]);
            let key = key_id.to_string();
            let mut status = MergeCheckStatus::default();
            status.record(
                [checked_record(
                    key_id,
                    40,
                    0,
                    vec![MergeFinding {
                        contract: key_id,
                        property: "state_idempotence",
                        severity: Severity::Violation,
                        settling,
                        // The class `policy::finding_class` gives the finding: a
                        // settled finding is report-only.
                        persistent: !matches!(settling, Some(IdempotenceSettling::SettledAfter(_))),
                    }],
                )],
                1,
                0,
                tokio::time::Instant::now(),
            );
            let snap = hosted_snap(&key);
            let view = merge_view(&status, &key_id);
            let html = contract_detail_html_from(&Some(snap), &key, true, Some(&view));
            merge_panel(&html)
        };

        let settled = rendered(Some(IdempotenceSettling::SettledAfter(1)));
        let never = rendered(Some(IdempotenceSettling::NeverSettled));

        assert_ne!(
            settled, never,
            "a contract that converges after one rewrite and one that never settles \
             must not render identically — that is the misreading #5462 exists to \
             prevent:\nsettled:\n{settled}\nnever:\n{never}"
        );
        assert!(
            settled.contains("converges"),
            "the settling case must say so in words the operator reads:\n{settled}"
        );
        // The ROW label, since the legend also says "report-only".
        assert!(
            settled.contains("Violation — settles after a rewrite (converges, report-only)"),
            "the settled row must say it is report-only:\n{settled}"
        );
        assert!(
            settled.contains(r#"<td class="right">yes</td></tr>"#),
            "a settled finding must show 'report-only: yes':\n{settled}"
        );
    }

    /// A report-only `Violation` must be labelled report-only.
    ///
    /// The panel reads the finding's class (`persistent`) for the generic label;
    /// this checks the ROW, since the legend below it mentions both classes and
    /// would satisfy a whole-card match.
    #[test]
    fn the_panel_labels_a_report_only_violation_as_report_only() {
        use freenet_stdlib::prelude::ContractInstanceId;

        let rendered = |property: &'static str, persistent: bool| {
            let key_id = ContractInstanceId::new([8u8; 32]);
            let key = key_id.to_string();
            let mut status = MergeCheckStatus::default();
            status.record(
                [checked_record(
                    key_id,
                    40,
                    0,
                    vec![MergeFinding {
                        contract: key_id,
                        property,
                        severity: Severity::Violation,
                        settling: None,
                        persistent,
                    }],
                )],
                1,
                0,
                tokio::time::Instant::now(),
            );
            let snap = hosted_snap(&key);
            let view = merge_view(&status, &key_id);
            let html = contract_detail_html_from(&Some(snap), &key, true, Some(&view));
            merge_panel(&html)
        };

        let report_only = rendered("path_agreement", false);
        assert!(
            report_only.contains("Violation (report-only)")
                && !report_only.contains(r#">Violation</span>"#),
            "a report-only finding was labelled as persistent:\n{report_only}"
        );
        // The "Report-only" column carries the class itself.
        assert!(
            report_only.contains(r#"<td class="right">yes</td></tr>"#),
            "a report-only finding must show 'report-only: yes':\n{report_only}"
        );
        let persistent = rendered("state_commutativity", true);
        assert!(
            persistent.contains(r#">Violation</span>"#)
                && !persistent.contains("Violation (report-only)"),
            "a persistent finding lost its label:\n{persistent}"
        );
        assert!(
            persistent.contains(r#"<td class="right">no</td></tr>"#),
            "a persistent finding must show 'report-only: no':\n{persistent}"
        );
    }

    /// State 4: checked, with findings — the state the whole card exists for.
    ///
    /// Each finding must show its property, and a `Violation` must read as
    /// visibly more serious than a `Diagnostic`: the former broke a law (marked
    /// report-only when its law is), the latter is legal but wasteful. A panel that only
    /// printed the bare enum name would satisfy "shows severity" without making
    /// the distinction an operator actually needs.
    ///
    /// This asserted the panel said "cannot converge" until #5462. That stopped
    /// being true of every `Violation`: `state_idempotence` now reports a
    /// canonicalizing contract, which breaks idempotence and still converges. The
    /// assertion is retargeted rather than dropped, because the property it
    /// guards — an explanation rather than a bare enum name — is unchanged.
    #[test]
    fn merge_card_lists_findings_with_severity_and_class_distinguished() {
        use freenet_stdlib::prelude::ContractInstanceId;

        let key_id = ContractInstanceId::new([5u8; 32]);
        let key = key_id.to_string();
        let mut status = MergeCheckStatus::default();
        status.record(
            [checked_record(
                key_id,
                40,
                0,
                vec![
                    MergeFinding {
                        contract: key_id,
                        property: "state_commutativity",
                        severity: Severity::Violation,
                        settling: None,
                        persistent: true,
                    },
                    MergeFinding {
                        contract: key_id,
                        property: "self_delta_empty",
                        severity: Severity::Diagnostic,
                        settling: None,
                        persistent: false,
                    },
                ],
            )],
            1,
            0,
            tokio::time::Instant::now(),
        );

        let snap = hosted_snap(&key);
        let view = merge_view(&status, &key_id);
        let html = contract_detail_html_from(&Some(snap), &key, true, Some(&view));
        let panel = merge_panel(&html);
        assert!(
            panel.contains("state_commutativity") && panel.contains("self_delta_empty"),
            "both findings for this contract must be listed — got:\n{panel}"
        );
        // The ROW label, not the bare word: the legend also says
        // "Violation", so a whole-card match passed whatever the row said.
        assert!(
            panel.contains(r#">Violation</span>"#),
            "a Violation must be explained, not just labelled with the bare \
             enum name — got:\n{panel}"
        );
        // The negative half, and the reason it is needed: `merge_panel` slices the
        // WHOLE card, so the legend explaining the pill is inside the string this
        // assertion inspects. Checking only that the new wording is present passed
        // happily while the legend two lines below still explained it with the old
        // claim — the page contradicting itself, in a commit titled "stop the
        // strings lying".
        assert!(
            !panel.contains("cannot converge"),
            "the card still claims every Violation cannot converge; since #5462 a \
             settling idempotence finding converges and is still a Violation — \
             got:\n{panel}"
        );
        assert!(
            panel.contains("legal but wasteful"),
            "a Diagnostic must be visibly distinguished from a Violation, \
             not merely a different word for the same thing — got:\n{panel}"
        );
    }

    /// The fleet-wide "could not judge" count must be surfaced when non-zero,
    /// independent of this contract's own state — it is information the
    /// operator needs regardless of which contract's page they are viewing.
    #[test]
    fn merge_card_surfaces_contracts_without_verdict_fleet_wide() {
        use freenet_stdlib::prelude::ContractInstanceId;

        let key_id = ContractInstanceId::new([6u8; 32]);
        let key = key_id.to_string();
        let mut status = MergeCheckStatus::default();
        status.record(
            [checked_record(key_id, 400, 0, vec![])],
            10,
            3,
            tokio::time::Instant::now(),
        );

        let snap = hosted_snap(&key);
        let view = merge_view(&status, &key_id);
        let html = contract_detail_html_from(&Some(snap), &key, true, Some(&view));
        let panel = merge_panel(&html);
        assert!(
            panel.contains('3'),
            "the unjudged count must be surfaced when non-zero — \
             got:\n{panel}"
        );
        assert!(
            panel
                .to_ascii_lowercase()
                .contains("could not reach a verdict"),
            "must be phrased as an inability to judge, not folded silently \
             into the clean result above it — got:\n{panel}"
        );
        assert!(
            panel.contains("most recent tick"),
            "the unjudged count is a per-TICK number and must be phrased as one. \
             The earlier wording ('on this node') read as a standing property of \
             the peer — got:\n{panel}"
        );
    }

    /// #5403 H1: a contract with a finding must never render the green pill,
    /// however many other contracts have been checked since.
    ///
    /// The two-window version kept a 256-entry checked list and a 64-entry
    /// findings list. `merge_law_card` picked its branch from the first and
    /// read the second, so a contract inside one and evicted from the other
    /// rendered "no merge-law violation was found for this contract" — for a
    /// contract the checker had positively found violating. Worse, that was
    /// the steady state: a re-detected finding was deduplicated rather than
    /// moved to the front, so the contract caught on every tick was the one
    /// likeliest to lose its finding while its checked entry was refreshed.
    ///
    /// A hundred intervening contracts is well past the old findings cap and
    /// well short of the checked cap, which is exactly the gap the bug lived
    /// in. This test fails against the two-list code.
    #[test]
    fn merge_card_keeps_a_finding_after_the_old_findings_cap_would_have_evicted_it() {
        use freenet_stdlib::prelude::ContractInstanceId;

        let key_id = ContractInstanceId::new([7u8; 32]);
        let key = key_id.to_string();
        let mut status = MergeCheckStatus::default();
        status.record(
            [checked_record(
                key_id,
                12,
                0,
                vec![MergeFinding {
                    contract: key_id,
                    property: "state_commutativity",
                    severity: Severity::Violation,
                    settling: None,
                    persistent: true,
                }],
            )],
            1,
            0,
            tokio::time::Instant::now(),
        );
        for i in 0..100u8 {
            let other = ContractInstanceId::new([100u8.wrapping_add(i); 32]);
            status.record(
                [checked_record(
                    other,
                    3,
                    0,
                    vec![MergeFinding {
                        contract: other,
                        property: "state_idempotence",
                        severity: Severity::Violation,
                        settling: None,
                        persistent: true,
                    }],
                )],
                1,
                0,
                tokio::time::Instant::now(),
            );
        }

        let snap = hosted_snap(&key);
        let view = merge_view(&status, &key_id);
        let html = contract_detail_html_from(&Some(snap), &key, true, Some(&view));
        let panel = merge_panel(&html);
        assert!(
            !panel
                .to_ascii_lowercase()
                .contains("no merge-law violation"),
            "a contract the checker FOUND violating rendered a clean result \
             because later contracts pushed its finding out of a separately \
             capped list — got:\n{panel}"
        );
        assert!(
            panel.contains("state_commutativity"),
            "the finding must still be listed while the contract is still in \
             the checked window — got:\n{panel}"
        );
    }

    /// #5403 H1, at the surface an operator reads: the card shows one row per
    /// broken law, not one per violating case.
    ///
    /// Driven end to end through the production assembly — a real probe of the
    /// deliberately-defective fixture contract, then `status::checked_contracts`,
    /// `MergeCheckStatus::record`, `view_for`, and the real page function. Every
    /// other merge-card test above hand-builds a `CheckedContract`, so none of them
    /// could see a defect in the code that BUILDS one; three review rounds each
    /// found a defect on that path and no test failed.
    ///
    /// Mode 6 (NEVER_SETTLES) breaks two merge laws on most generated cases, and one
    /// probe returns thirteen findings across those two. Before the fix the card
    /// rendered thirteen rows, eleven of them byte-identical duplicates, which then
    /// persisted for the record's whole residency in the window because later ticks
    /// deduplicate AGAINST them.
    #[tokio::test(flavor = "multi_thread")]
    async fn merge_card_renders_one_row_per_broken_law_from_a_real_probe()
    -> Result<(), Box<dyn std::error::Error>> {
        // Keep in sync with the mode constants in
        // `tests/test-contract-conformance/src/lib.rs`.
        const NEVER_SETTLES: u8 = 6;

        let (id, report, findings) =
            crate::conformance::shadow::probe_fixture_contract(NEVER_SETTLES).await?;
        let distinct: std::collections::BTreeSet<&str> = findings
            .iter()
            .map(|f| f.violation.property.as_str())
            .collect();
        assert!(
            findings.len() > distinct.len() && distinct.len() > 1,
            "the probe returned {} findings across {} properties, so this test can \
             no longer tell one row per LAW from one row per CASE: {report:?}",
            findings.len(),
            distinct.len()
        );

        let mut status = MergeCheckStatus::default();
        status.record(
            crate::conformance::status::checked_contracts(&report.judged, &findings),
            report.judged.len(),
            report.without_verdict,
            tokio::time::Instant::now(),
        );

        let key = id.to_string();
        let snap = hosted_snap(&key);
        let view = merge_view(&status, &id);
        let html = contract_detail_html_from(&Some(snap), &key, true, Some(&view));
        let panel = merge_panel(&html);

        let rows = panel.matches("<tr><td>").count();
        assert_eq!(
            rows,
            distinct.len(),
            "the card rendered {rows} finding rows for {} broken laws — a single \
             broken law repeated across a probe's cases becomes a wall of identical \
             rows. got:\n{panel}",
            distinct.len()
        );
        for property in &distinct {
            assert_eq!(
                panel.matches(property).count(),
                1,
                "{property} appears more than once on the card:\n{panel}"
            );
        }
        Ok(())
    }

    /// A checker that has stopped publishing must say so, not present its last
    /// tick as a current result.
    ///
    /// `status::publish` is reached from two places in `capture::run_writer`, and
    /// a peer can stop reaching either indefinitely while the old snapshot
    /// stands: the probe task can panic, a probe can hang so `in_flight` never
    /// clears and no further tick starts, or the writer task can be gone. A peer
    /// whose probe has been dead for a week would otherwise keep serving that
    /// week-old "no violation found" with nothing on the page to say when it was
    /// established.
    #[test]
    fn merge_card_reports_a_frozen_checker_rather_than_a_current_clean_result() {
        use freenet_stdlib::prelude::ContractInstanceId;

        let key_id = ContractInstanceId::new([8u8; 32]);
        let key = key_id.to_string();
        let mut status = MergeCheckStatus::default();
        status.record(
            [checked_record(key_id, 30, 0, vec![])],
            1,
            0,
            tokio::time::Instant::now(),
        );

        let snap = hosted_snap(&key);
        // A week later. `view_for` takes `now` so the staleness branch does not
        // need a week of wall clock to reach.
        let a_week = std::time::Duration::from_secs(7 * 24 * 60 * 60);
        let view = status.view_for(Some(&key_id), tokio::time::Instant::now() + a_week);
        let html = contract_detail_html_from(&Some(snap), &key, true, Some(&view));
        let panel = merge_panel(&html);
        assert!(
            panel.contains("has not published"),
            "a week-old snapshot rendered as a current result, with nothing on \
             the card saying when the checker last ran — got:\n{panel}"
        );
        assert!(
            panel.contains("Last checker tick"),
            "every state with a snapshot must show how old that snapshot is — \
             got:\n{panel}"
        );
    }

    /// #5403 M1: a contract the checker has FOUND VIOLATING must not render as one
    /// this node has never heard of.
    ///
    /// The page short-circuited to `contract_not_found.html` — "This node knows
    /// nothing about &lt;key&gt;" — whenever the contract was absent from the
    /// subscribed, hosted and governance sections of the snapshot, and threw the
    /// already-computed merge view away. Those three empty and a merge record present
    /// is not a corner: the checked window holds ~32 hours while the hosting cache
    /// evicts under budget pressure well inside that, and
    /// `network_status::get_snapshot()` returning `None` empties all three at once.
    /// So the state the page denied all knowledge of is exactly the state where it
    /// had the most alarming thing to say.
    #[test]
    fn a_contract_absent_from_the_snapshot_but_found_violating_is_not_reported_unknown() {
        use freenet_stdlib::prelude::ContractInstanceId;

        let key_id = ContractInstanceId::new([21u8; 32]);
        let key = key_id.to_string();
        let mut status = MergeCheckStatus::default();
        status.record(
            [checked_record(
                key_id,
                8,
                0,
                vec![MergeFinding {
                    contract: key_id,
                    property: "state_commutativity",
                    severity: Severity::Violation,
                    settling: None,
                    persistent: true,
                }],
            )],
            1,
            0,
            tokio::time::Instant::now(),
        );
        let view = merge_view(&status, &key_id);

        // No snapshot at all: the harshest form of the case, and one a live node
        // reaches whenever `get_snapshot()` returns None.
        let html = contract_detail_html_from(&None, &key, true, Some(&view));
        assert!(
            !html.contains("knows nothing about"),
            "the page denied all knowledge of a contract it had positively found \
             violating a merge law — got:\n{html}"
        );
        let panel = merge_panel(&html);
        assert!(
            panel.contains("state_commutativity"),
            "the finding must still be shown when the contract is absent from the \
             snapshot's other sections — got:\n{panel}"
        );
    }

    /// The not-found page must still be reachable, or the fix above would simply
    /// have deleted a state.
    ///
    /// A key nothing knows anything about — no snapshot entry AND no merge record —
    /// is genuinely unknown and must say so, rather than rendering an empty detail
    /// page that reads as a contract with nothing wrong with it.
    #[test]
    fn a_contract_nothing_knows_about_is_still_reported_unknown() {
        use freenet_stdlib::prelude::ContractInstanceId;

        let key_id = ContractInstanceId::new([22u8; 32]);
        let other = ContractInstanceId::new([23u8; 32]);
        let key = key_id.to_string();
        // The checker HAS published, and has a record — for a different contract.
        let mut status = MergeCheckStatus::default();
        status.record(
            [checked_record(other, 5, 0, vec![])],
            1,
            0,
            tokio::time::Instant::now(),
        );
        let view = merge_view(&status, &key_id);
        assert!(
            view.contract.is_none(),
            "this test only means something while the requested contract has no record"
        );

        let html = contract_detail_html_from(&None, &key, true, Some(&view));
        assert!(
            html.contains("knows nothing about"),
            "a genuinely unknown contract stopped being reported as unknown, so the \
             merge-record exemption swallowed the not-found state entirely — \
             got:\n{html}"
        );
    }

    /// #5403 M2: "when was THIS contract last checked?" must be answered with this
    /// contract's own record, not with the node's most recent tick.
    ///
    /// The card put node-wide `published_secs_ago` in the same info-grid as the
    /// per-contract case counts, immediately beside "No merge-law violation was found
    /// for this contract the last time it was checked". The checker probes at most two
    /// contracts per fifteen-minute tick against a window holding 256, so a contract
    /// judged twenty hours ago rendered as checked three minutes ago — a confident
    /// freshness claim about a stale result. It is the same misattribution the PR had
    /// already fixed one row up for the COUNTS; see `status::judged_last_tick`.
    #[test]
    fn merge_card_ages_this_contract_from_its_own_record_not_the_last_node_tick() {
        use freenet_stdlib::prelude::ContractInstanceId;

        let key_id = ContractInstanceId::new([24u8; 32]);
        let key = key_id.to_string();
        let judged_at = tokio::time::Instant::now();
        // Added rather than subtracted: `Instant` is monotonic from boot, so
        // `now - 20h` panics on a host that has been up for less than that.
        let twenty_hours = std::time::Duration::from_secs(20 * 60 * 60);

        let mut status = MergeCheckStatus::default();
        status.record([checked_record(key_id, 12, 0, vec![])], 1, 0, judged_at);
        // Twenty hours of ticks that never touched this contract. The node is
        // perfectly healthy; the record is not fresh.
        status.record([], 2, 0, judged_at + twenty_hours);

        let snap = hosted_snap(&key);
        let view = status.view_for(Some(&key_id), judged_at + twenty_hours);
        let html = contract_detail_html_from(&Some(snap), &key, true, Some(&view));
        let panel = merge_panel(&html);

        assert!(
            panel.contains("This contract last checked"),
            "the card gives no per-contract age at all, so the only age on it is the \
             node's — got:\n{panel}"
        );
        assert!(
            panel.contains("20h"),
            "a contract judged twenty hours ago is rendered as checked at the node's \
             most recent tick, beside a sentence about what was found 'the last time \
             it was checked' — got:\n{panel}"
        );
        // And the node-wide number is still there, still labelled as node-wide.
        assert!(
            panel.contains("Last checker tick"),
            "the node-wide tick age must remain: a frozen checker is a different \
             fault from a stale record, and the card has to be able to show both — \
             got:\n{panel}"
        );
    }

    /// The value rendered against one `info-label` in the merge card.
    ///
    /// Both ages sit in the same `info-grid` and both end in " ago", so a
    /// `panel.contains("5m")` cannot tell which of them it matched — and the whole
    /// question these two tests ask is which clock answered which label.
    fn info_value(panel: &str, label: &str) -> String {
        let anchor = format!(r#">{label}</div><div class="info-value">"#);
        let start = panel
            .find(&anchor)
            .unwrap_or_else(|| panic!("the card renders no `{label}` row:\n{panel}"))
            + anchor.len();
        let end = panel[start..]
            .find("</div>")
            .expect("an info-value must be closed");
        panel[start..start + end].to_string()
    }

    /// #5403 L3: re-checking a contract must refresh its per-contract age.
    ///
    /// `MergeCheckStatus::record` stamps `checked_at` in BOTH of its arms. Confining
    /// that assignment to the insert (`None`) arm compiles, and the test above cannot
    /// see it: that test records the contract ONCE, so it only ever drives the insert
    /// arm. A contract the checker looks at every tick would then render with the age
    /// of the first time it was ever seen, growing without bound while the checker
    /// was in fact judging it every fifteen minutes — M2's mirror image (there the
    /// per-contract age was too fresh; here it would be too stale), and the same
    /// fault of the card answering one question with another clock.
    #[test]
    fn re_checking_a_contract_refreshes_its_per_contract_age() {
        use freenet_stdlib::prelude::ContractInstanceId;

        let key_id = ContractInstanceId::new([26u8; 32]);
        let key = key_id.to_string();
        let first_seen = tokio::time::Instant::now();
        let twenty_hours = std::time::Duration::from_secs(20 * 60 * 60);
        let five_minutes = std::time::Duration::from_secs(5 * 60);

        let mut status = MergeCheckStatus::default();
        // First sight: the insert arm.
        status.record([checked_record(key_id, 12, 0, vec![])], 1, 0, first_seen);
        // Twenty hours later the checker comes back to the SAME contract: the merge
        // arm, which is the arm nothing covered.
        status.record(
            [checked_record(key_id, 3, 0, vec![])],
            1,
            0,
            first_seen + twenty_hours,
        );

        let snap = hosted_snap(&key);
        let view = status.view_for(Some(&key_id), first_seen + twenty_hours + five_minutes);
        let html = contract_detail_html_from(&Some(snap), &key, true, Some(&view));
        let panel = merge_panel(&html);

        let per_contract = info_value(&panel, "This contract last checked");
        let node_wide = info_value(&panel, "Last checker tick");
        assert_eq!(
            per_contract, node_wide,
            "the contract was re-checked by the most recent tick, so its own age and \
             the node's must agree. They do not, which means the merge arm left \
             `checked_at` at first sight: a contract judged every tick renders as one \
             last looked at hours or days ago — got {per_contract:?} against \
             {node_wide:?} in:\n{panel}"
        );
        assert!(
            !per_contract.contains("20h"),
            "the re-checked contract is aged from when it was FIRST seen, not from \
             the tick that last judged it — got {per_contract:?} in:\n{panel}"
        );
        // The accumulation the merge arm also owns, so this test fails loudly rather
        // than vacuously if a refactor stops merging records at all.
        assert!(
            panel.contains("15 reached a verdict"),
            "the two ticks' case counts did not accumulate, so the merge arm did not \
             run and this test proves nothing about it — got:\n{panel}"
        );
    }

    /// #5403 L2: a contract with no record must still show how old the snapshot is.
    ///
    /// The card's own doc says every state that has a snapshot renders when that
    /// snapshot was published. The no-record branch did not: the publish age reached
    /// it only through the staleness note, which fires at three missed ticks. Below
    /// that threshold — a checker that died fourteen minutes ago — "this contract has
    /// not been checked recently" carried no age at all, and a busy checker that has
    /// simply not got round to this contract rendered identically to one that had
    /// stopped. That is the same absence-reads-as-fine conflation this subsystem
    /// exists to stop, in the one state where the page has nothing else to say.
    #[test]
    fn a_contract_with_no_record_still_shows_how_old_the_snapshot_is() {
        use freenet_stdlib::prelude::ContractInstanceId;

        let key_id = ContractInstanceId::new([27u8; 32]);
        let other = ContractInstanceId::new([28u8; 32]);
        let key = key_id.to_string();
        let published = tokio::time::Instant::now();

        // The checker HAS published — for a different contract, so the requested one
        // has no record.
        let mut status = MergeCheckStatus::default();
        status.record([checked_record(other, 5, 0, vec![])], 1, 0, published);

        // Well inside `STALE_AFTER` (45 minutes), so the staleness note does NOT
        // fire and cannot supply the age on this branch's behalf. That is the whole
        // window the branch was blind in.
        let view = status.view_for(
            Some(&key_id),
            published + std::time::Duration::from_secs(840),
        );
        assert!(
            view.contract.is_none() && !view.stale,
            "this test only means anything for a fresh snapshot with no record for \
             the requested contract"
        );

        let snap = hosted_snap(&key);
        let html = contract_detail_html_from(&Some(snap), &key, true, Some(&view));
        let panel = merge_panel(&html);

        assert!(
            panel.contains("has not been checked recently"),
            "this test must be reading the no-record branch — got:\n{panel}"
        );
        assert_eq!(
            info_value(&panel, "Last checker tick"),
            "14m ago",
            "the no-record state renders no snapshot age, so an operator cannot tell \
             a busy checker that has not reached this contract from one that stopped \
             fourteen minutes ago — got:\n{panel}"
        );
    }

    /// #5403 M4: the unjudged count's explanation must name what it actually counts.
    ///
    /// It was explained as "every case it tried was inconclusive, or related state
    /// exceeded its budget", which names the two rarest entries on the list
    /// `shadow::ShadowReport::without_verdict` accumulates. That list also holds: no
    /// contract store, an empty corpus, code that would not resolve, an oracle that
    /// would not build, setup that exhausted the time budget before one case ran, a
    /// dead probe task, and `awaiting_samples` — for most of which ZERO cases were
    /// tried, and on a warming-up peer `awaiting_samples` dominates outright. An
    /// operator reading the old sentence would go looking for contracts whose cases
    /// were all inconclusive and find none.
    #[test]
    fn merge_card_explains_the_unjudged_count_by_what_it_counts() {
        use freenet_stdlib::prelude::ContractInstanceId;

        let key_id = ContractInstanceId::new([25u8; 32]);
        let key = key_id.to_string();
        let mut status = MergeCheckStatus::default();
        status.record(
            [checked_record(key_id, 40, 0, vec![])],
            1,
            4,
            tokio::time::Instant::now(),
        );

        let snap = hosted_snap(&key);
        let view = merge_view(&status, &key_id);
        let html = contract_detail_html_from(&Some(snap), &key, true, Some(&view));
        let panel = merge_panel(&html);

        assert!(
            panel.contains("no samples collected"),
            "the dominant cause on a warming-up peer — focus picked a contract the \
             sampler holds nothing for — is not named at all — got:\n{panel}"
        );
        assert!(
            !panel.contains("every case it tried was inconclusive"),
            "the explanation still asserts that every unjudged contract ran cases, \
             which is false for most of them and for all of the common ones — \
             got:\n{panel}"
        );
    }

    /// #5403 L6: every property name these card tests plant must be one the checker
    /// can actually emit.
    ///
    /// `merge_card_lists_findings_with_severity_and_class_distinguished` asserted on
    /// `self_delta_size`, which `ConformanceProperty::as_str` cannot produce — the
    /// real name is `self_delta_empty`. The test was internally consistent (it planted
    /// the string and then found it), so it passed while asserting about a card state
    /// no node will ever render, and the property it claimed to cover — that a
    /// Diagnostic renders distinguishably from a Violation — was never exercised
    /// against a real Diagnostic property at all.
    ///
    /// Fixing the one literal would leave the class open, so this reads every
    /// `MergeFinding` property literal planted in this file and checks it against
    /// `ConformanceProperty::ALL`. A future fixture invented out of thin air fails
    /// here instead of quietly testing nothing.
    ///
    /// Nothing in this doc comment may spell the scrape's needle, or the scrape finds
    /// its own prose — which it did on the first run, and failed loudly rather than
    /// silently, because an unreal name is exactly what it rejects.
    #[test]
    fn merge_card_fixtures_only_use_property_names_the_checker_can_emit() {
        use crate::conformance::property::ConformanceProperty;

        let real: std::collections::BTreeSet<&str> = ConformanceProperty::ALL
            .iter()
            .map(|p| p.as_str())
            .collect();

        let src = include_str!("home_page.rs");
        let needle = "property: \"";
        let mut planted: Vec<&str> = Vec::new();
        let mut from = 0usize;
        while let Some(found) = src[from..].find(needle) {
            let start = from + found + needle.len();
            let end = start
                + src[start..]
                    .find('"')
                    .expect("an unterminated string literal in this file's own source");
            planted.push(&src[start..end]);
            from = end;
        }

        assert!(
            !planted.is_empty(),
            "no `property: \"…\"` fixture was found in this file, so this test has \
             stopped reading what it claims to read — the fixtures were probably \
             renamed or moved, and it is now vacuous"
        );
        for name in &planted {
            assert!(
                real.contains(name),
                "the merge-card fixtures plant `{name}`, which no \
                 ConformanceProperty produces. A card test built on a name the \
                 checker cannot emit asserts about a state no node will ever render. \
                 Real names: {real:?}"
            );
        }
    }

    /// The Playwright fixture's markup must stay in step with what the server
    /// actually emits.
    ///
    /// `dashboard-table-filter.spec.ts` builds its own filter controls and
    /// table, because BOTH cards that carry them short-circuit to an empty
    /// variant when they have no rows — and the Playwright harness node is a
    /// single isolated peer with neither peers nor subscribed contracts, so on
    /// CI the real controls are never on the page. That was found the hard
    /// way: an earlier version of the spec asserted the controls were
    /// unconditional and failed in CI.
    ///
    /// A hand-built fixture is only safe while it matches reality, so this
    /// test pins every hook the spec selects on. If you change the markup in
    /// `table_filter_controls`, this fails and tells you to change the spec
    /// too — which is the whole point, because the spec would otherwise keep
    /// passing against markup the server no longer produces.
    #[test]
    fn filter_fixture_markup_matches_table_filter_controls() {
        let mut snap = base_snapshot();
        snap.open_connections = 2;
        snap.peers = vec![sample_peer("10.0.0.1:31337", 0.25)];
        let html = build_peers_card(&Some(snap));

        // Every selector `dashboard-table-filter.spec.ts` and
        // `dashboard-keyboard.spec.ts` depend on. Keep this list, the first
        // spec's `fixtureCardHtml` and the second's `fixtureHtml` in lockstep.
        for hook in [
            r#"class="table-filter""#,
            r#"data-filter-for="#,
            r#"class="tf-input""#,
            r#"type="search""#,
            r#"class="tf-status""#,
            r#"class="tf-toggle""#,
            r#"aria-expanded="false""#,
            r#"class="table-wrap""#,
            r#"class="sortable""#,
            r#"data-table-id="#,
            r#"data-sort-type="#,
            r#"<button type="button" class="sort-btn">"#,
        ] {
            assert!(
                html.contains(hook),
                "the Playwright fixture selects on `{hook}`, which the server \
                 no longer emits. Update `fixtureCardHtml` in \
                 crates/core/tests/playwright/tests/dashboard-table-filter.spec.ts \
                 to match, or the spec will pass against markup that does not \
                 exist — got:\n{html}"
            );
        }
    }

    /// Both long tables must carry filter controls wired to their own table.
    ///
    /// The peers table rendered 210 rows on a production gateway — 70% of an
    /// 11,780px page — with no way to locate a single row.
    #[test]
    fn long_tables_render_filter_controls_bound_to_their_table() {
        let mut snap = base_snapshot();
        snap.open_connections = 2;
        snap.peers = vec![sample_peer("10.0.0.1:31337", 0.25)];
        let peers_html = build_peers_card(&Some(snap));
        assert!(
            peers_html.contains(r#"data-filter-for="peers""#),
            "peers filter must target the peers table — got:\n{peers_html}"
        );
        assert!(
            peers_html.contains(r#"data-table-id="peers""#),
            "the targeted table id must exist on the page — got:\n{peers_html}"
        );

        let mut snap2 = base_snapshot();
        snap2.open_connections = 2;
        snap2.contracts = vec![crate::node::network_status::ContractSnapshot {
            key_short: "AAA1...".to_string(),
            key_full: "AAA123XYZ".to_string(),
            instance_id: "AAA123XYZ".to_string(),
            subscribed_secs: 100,
            last_updated_secs: Some(5),
            is_receiving_updates: true,
            in_use: true,
        }];
        let contracts_html = build_contracts_card(&Some(snap2));
        assert!(
            contracts_html.contains(r#"data-filter-for="contracts""#),
            "contracts filter must target the contracts table — got:\n{contracts_html}"
        );
    }

    /// The controls must be reachable without a mouse and announce changes.
    ///
    /// The status line updates as you type, so it needs a live region or a
    /// screen-reader user gets no feedback that the table changed under them.
    #[test]
    fn filter_controls_are_labelled_and_announced() {
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.peers = vec![sample_peer("10.0.0.1:31337", 0.25)];
        let html = build_peers_card(&Some(snap));
        assert!(
            html.contains(r#"aria-label="Filter peers""#),
            "the input needs an accessible name — got:\n{html}"
        );
        assert!(
            html.contains(r#"aria-live="polite""#),
            "the row-count status must be announced as it changes — got:\n{html}"
        );
        assert!(
            html.contains(r#"aria-expanded="false""#),
            "the collapse toggle must expose its state — got:\n{html}"
        );
    }

    /// The toggle ships hidden.
    ///
    /// It is the JS that decides whether there is anything to collapse; a
    /// toggle visible before that decision would flash on every refresh, and
    /// on a small node would offer to expand a table that is already whole.
    #[test]
    fn filter_toggle_starts_hidden_for_the_js_to_reveal() {
        let mut snap = base_snapshot();
        snap.open_connections = 1;
        snap.peers = vec![sample_peer("10.0.0.1:31337", 0.25)];
        let html = build_peers_card(&Some(snap));
        assert!(
            html.contains(r#"class="tf-toggle" hidden"#),
            "the toggle must start hidden — got:\n{html}"
        );
    }

    // ─── Contract ban-list card (#4302) ────────────────────────────

    use crate::node::network_status::{BanListEntry, BanListSnapshot, BanReasonSnapshot};

    fn mk_ban_entry(id: &str, reason: BanReasonSnapshot, expires_in_secs: u64) -> BanListEntry {
        BanListEntry {
            instance_id: id.to_string(),
            reason,
            expires_in_secs,
        }
    }

    /// Regression for #4830: nothing outside tests adds to the ban list, so
    /// the card stood empty on every node while saying the mechanism was
    /// "active and currently idle".
    #[test]
    fn ban_list_card_hidden_while_list_is_empty() {
        assert_eq!(build_ban_list_card(&Some(base_snapshot())), "");
        let page = homepage_html_for(Some(base_snapshot()), false);
        assert!(!page.contains("Contract Ban List"));
    }

    // Superseded by #6932: the empty card is no longer rendered (#4830). Replaced by
    // ban_list_card_hidden_while_list_is_empty.
    #[ignore]
    #[test]
    fn ban_list_card_empty_state_renders_count_zero_and_idle_message() {
        // Empty list still renders the card so operators can tell the
        // mechanism is active-but-idle (the issue's core motivation),
        // not unwired. Count tile shows 0.
        let snap = base_snapshot();
        let html = build_ban_list_card(&Some(snap));
        assert!(
            html.contains("Contract Ban List"),
            "card must render its heading even when empty — got:\n{html}"
        );
        assert!(
            html.contains(
                r#"<div class="g-norm-label">On ban list</div><div class="g-norm-value">0</div>"#
            ),
            "empty state must show a 0 count tile — got:\n{html}"
        );
        assert!(
            html.contains("0 contracts currently banned"),
            "empty state must say 0 contracts banned — got:\n{html}"
        );
        assert!(
            html.contains("active and currently idle"),
            "empty state must distinguish idle-but-active from unwired — got:\n{html}"
        );
        assert!(
            !html.contains("<table"),
            "empty state must not render an entry table — got:\n{html}"
        );
    }

    #[test]
    fn ban_list_card_lists_entries_with_key_reason_and_expiry() {
        // The two concrete asks: count tile + entry list (key, reason,
        // expiry remaining). Pin all three columns for both reasons.
        let mut snap = base_snapshot();
        snap.ban_list = BanListSnapshot {
            count: 2,
            capacity_rejected_total: 0,
            entries: vec![
                mk_ban_entry("AutoBannedContract11111", BanReasonSnapshot::AutoMad, 1800),
                mk_ban_entry("OperatorBannedContract22", BanReasonSnapshot::Operator, 90),
            ],
        };
        let html = build_ban_list_card(&Some(snap));
        // Count tile.
        assert!(
            html.contains(r#"<div class="g-norm-value">2</div>"#),
            "count tile must show 2 — got:\n{html}"
        );
        // Keys appear.
        assert!(
            html.contains("AutoBannedContract11111"),
            "auto-banned contract id must appear — got:\n{html}"
        );
        assert!(
            html.contains("OperatorBannedContract22"),
            "operator-banned contract id must appear — got:\n{html}"
        );
        // Reasons distinguish AutoMad vs Operator. The AutoMad path is
        // dormant (governance default-Off, being replaced by demand-driven
        // eviction), so its label is de-emphasized as legacy/dormant.
        assert!(
            html.contains("auto (legacy governance, dormant)"),
            "AutoMad ban must render the de-emphasized legacy-governance reason — got:\n{html}"
        );
        assert!(
            html.contains(">operator<"),
            "Operator ban must render an 'operator' reason — got:\n{html}"
        );
        // Expiry remaining: 90s formatted, and 1800s as 30m.
        assert!(
            html.contains("30m left") || html.contains("30m 0s left"),
            "expiry remaining must render the 1800s ban as ~30m — got:\n{html}"
        );
        assert!(
            html.contains("1m 30s left") || html.contains("90s left"),
            "expiry remaining must render the 90s ban — got:\n{html}"
        );
    }

    #[test]
    fn ban_list_card_singular_count_pluralization() {
        // Boundary: count == 1 must read "1 contract", not "1 contracts".
        let mut snap = base_snapshot();
        snap.ban_list = BanListSnapshot {
            count: 1,
            capacity_rejected_total: 0,
            entries: vec![mk_ban_entry("OnlyBanned1", BanReasonSnapshot::AutoMad, 600)],
        };
        let html = build_ban_list_card(&Some(snap));
        assert!(
            html.contains("1 contract currently banned"),
            "count==1 must use singular 'contract' — got:\n{html}"
        );
        assert!(
            !html.contains("1 contracts currently banned"),
            "count==1 must not say '1 contracts' — got:\n{html}"
        );
    }

    #[test]
    fn ban_list_card_shows_capacity_rejection_note_when_nonzero() {
        // The capacity-rejection counter is the operator's signal that
        // the bounded list is overflowing — surface it only when > 0.
        let mut snap = base_snapshot();
        snap.ban_list = BanListSnapshot {
            count: 1,
            capacity_rejected_total: 5,
            entries: vec![mk_ban_entry("AtCapacity1", BanReasonSnapshot::AutoMad, 300)],
        };
        let html = build_ban_list_card(&Some(snap));
        assert!(
            html.contains("5 bans rejected"),
            "non-zero capacity rejection must surface a note — got:\n{html}"
        );
        assert!(
            html.contains("list at capacity"),
            "capacity note must explain the cause — got:\n{html}"
        );
    }

    /// The dashboard's text does not use em-dashes. `cards.rs` is checked whole,
    /// comments included, so no card has to be rendered in every state.
    #[test]
    fn cards_have_no_em_dashes() {
        let src = include_str!("home_page/cards.rs");
        assert!(src.contains("fn build_peers_card"), "wrong file");
        let found: Vec<_> = (1..)
            .zip(src.lines())
            .filter(|(_, line)| {
                ["\u{2014}", "&mdash;", "&#8212;", "&#x2014;", "\\u{2014}"]
                    .iter()
                    .any(|dash| line.contains(dash))
            })
            .collect();
        assert!(found.is_empty(), "em-dashes in cards.rs: {found:#?}");
    }

    #[test]
    fn ban_list_card_hides_capacity_note_when_zero() {
        // Common case: no capacity pressure → no clutter.
        let mut snap = base_snapshot();
        snap.ban_list = BanListSnapshot {
            count: 1,
            capacity_rejected_total: 0,
            entries: vec![mk_ban_entry("Normal1", BanReasonSnapshot::Operator, 300)],
        };
        let html = build_ban_list_card(&Some(snap));
        assert!(
            !html.contains("rejected"),
            "zero capacity rejections must not render the note — got:\n{html}"
        );
    }

    #[test]
    fn ban_list_card_omits_when_snap_is_none() {
        let html = build_ban_list_card(&None);
        assert!(html.is_empty());
    }

    #[tokio::test]
    async fn dashboard_html_routes_set_anti_framing_headers() {
        use axum::http::header::{
            CACHE_CONTROL, CONTENT_SECURITY_POLICY, CONTENT_TYPE, X_CONTENT_TYPE_OPTIONS,
            X_FRAME_OPTIONS,
        };

        let responses = [
            ("/", homepage(None).await.into_response()),
            (
                "/peer/127.0.0.1:31337",
                peer_detail(Path("127.0.0.1:31337".into()))
                    .await
                    .into_response(),
            ),
            ("/routing", routing().await.into_response()),
            (
                "/contract/test-key",
                contract_detail(Path("test-key".into()))
                    .await
                    .into_response(),
            ),
        ];

        for (route, resp) in responses {
            assert_eq!(
                resp.headers()
                    .get(X_FRAME_OPTIONS)
                    .and_then(|v| v.to_str().ok()),
                Some("DENY"),
                "{route} must set X-Frame-Options: DENY"
            );
            let csp = resp
                .headers()
                .get(CONTENT_SECURITY_POLICY)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            assert!(
                csp.contains("frame-ancestors 'none'"),
                "{route} must set CSP frame-ancestors 'none' (got {csp:?})"
            );
            assert_eq!(
                resp.headers()
                    .get(X_CONTENT_TYPE_OPTIONS)
                    .and_then(|v| v.to_str().ok()),
                Some("nosniff"),
                "{route} must set X-Content-Type-Options: nosniff"
            );
            assert_eq!(
                resp.headers()
                    .get(CACHE_CONTROL)
                    .and_then(|v| v.to_str().ok()),
                Some("no-store"),
                "{route} must not be cached: dashboard.js takes a page load as \
                 proof that the node answered"
            );
            let ct = resp
                .headers()
                .get(CONTENT_TYPE)
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            assert!(
                ct.starts_with("text/html"),
                "{route} must preserve text/html content-type (got {ct:?})"
            );
        }
    }

    const CANNOT_CONNECT_PORT: u16 = 31361;

    /// The home page a minute and a bit after start, built the way the node
    /// builds it (recorded events -> snapshot -> page), after `failures`
    /// failed attempts to reach one gateway. With `connected`, a peer connects
    /// before the failures.
    fn page_after_nat_failures(failures: u32, connected: bool) -> String {
        use crate::node::network_status as ns;
        let _lock = ns::lock_global_state_for_test();
        let _scope = ns::ScopedStatus::new();
        ns::init(CANNOT_CONNECT_PORT, Default::default(), "0.2.180".into());
        if connected {
            ns::record_peer_connected("10.9.8.1:31337".parse().unwrap(), None, None);
            ns::record_nat_attempt(true);
        }
        for _ in 0..failures {
            ns::record_gateway_failure(
                "10.9.8.7:31337".parse().unwrap(),
                ns::FailureReason::NatTraversalFailed,
            );
        }
        let later = std::time::Instant::now() + std::time::Duration::from_secs(90);
        homepage_html_for(ns::snapshot_at(later), false)
    }

    /// Splits a home page into its Apps and Diagnostics panels.
    fn apps_and_diagnostics(html: &str) -> (&str, &str) {
        let apps = html.find(r#"id="dash-panel-apps""#).unwrap();
        let diag = html.find(r#"id="dash-panel-diagnostics""#).unwrap();
        (&html[apps..diag], &html[diag..])
    }

    /// The "cannot connect" text of a panel, from its opening tag to its end.
    fn connection_help(panel: &str) -> &str {
        let start = panel
            .find(r#"<div class="connect-help">"#)
            .unwrap_or_else(|| panic!("no connection help in:\n{panel}"));
        let end = panel[start..].find("</div>").unwrap();
        &panel[start..start + end]
    }

    /// Regression: with 0 peers the page said "Unable to connect" in red and
    /// "Failed attempts are normal" just below, until the fifth failure.
    #[test]
    fn disconnected_page_gives_one_cause_at_any_number_of_failures() {
        for failures in [0, 1, 2, 5, 12] {
            let html = page_after_nat_failures(failures, false);
            let (apps, diag) = apps_and_diagnostics(&html);
            for panel in [apps, diag] {
                assert!(panel.contains("health-trouble"), "{failures}: {panel}");
                assert!(
                    !panel.contains("are normal")
                        && !panel.contains("is normal")
                        && !panel.contains("(normal)"),
                    "{failures} failure(s): the page calls them normal: {panel}"
                );
            }
            // The banner's steps already say what to do about the port.
            assert!(!diag.contains("nat-advice"), "{failures}: {diag}");
            // The one gateway is listed once, however often it failed.
            assert_eq!(
                diag.matches("<li><code>10.9.8.7:31337</code>").count(),
                usize::from(failures > 0),
                "{failures}: {diag}"
            );
            if failures > 1 {
                assert!(diag.contains(&format!("</code> ({failures} times): ")));
            }
        }
    }

    /// Both tabs name the port and give the same steps, in the same order.
    #[test]
    fn disconnected_banner_names_the_port_and_the_same_steps_on_both_tabs() {
        let html = page_after_nat_failures(2, false);
        let (apps, diag) = apps_and_diagnostics(&html);
        let help = connection_help(apps);
        assert_eq!(help, connection_help(diag));
        assert!(help.contains("Unable to connect"), "{help}");
        assert!(
            help.contains(&format!("UDP port <code>{CANNOT_CONNECT_PORT}</code>")),
            "{help}"
        );
        let steps = ["is online", "firewall", "router"].map(|s| help.find(s).expect(s));
        assert!(steps.is_sorted(), "steps out of order: {help}");
        assert_eq!(help.matches("<li>").count(), steps.len());
        assert!(!help.contains('\u{2014}') && !help.contains("&mdash;"));
    }

    /// A version mismatch has its own fix, so the port steps and the blocked
    /// port verdict must not compete with it.
    #[test]
    fn disconnected_version_mismatch_does_not_also_blame_the_port() {
        use crate::node::network_status::NAT_MIN_ATTEMPTS_FOR_VERDICT;
        let mut snap = base_snapshot();
        snap.health = HealthLevel::Trouble;
        snap.nat_stats.attempts = NAT_MIN_ATTEMPTS_FOR_VERDICT;
        snap.nat_stats.recent_attempts = NAT_MIN_ATTEMPTS_FOR_VERDICT;
        snap.failures.push(FailureSnapshot {
            address: "10.0.0.1:31337".parse().unwrap(),
            reason_html: "<strong>Version mismatch</strong>".to_string(),
        });
        let html = homepage_html_for(Some(snap), false);
        assert!(html.contains("Version mismatch: this Freenet is older"));
        for port_blame in [
            r#"class="connect-help""#,
            "Port may be blocked",
            r#"class="nat-advice""#,
        ] {
            assert!(!html.contains(port_blame), "{port_blame} shown");
        }
    }

    /// #3666: without IPv4, opening or forwarding a port cannot help, so no
    /// part of the page asks for it.
    #[test]
    fn page_without_ipv4_says_so_instead_of_blaming_the_firewall() {
        use crate::node::network_status as ns;
        let _lock = ns::lock_global_state_for_test();
        let _scope = ns::ScopedStatus::new();
        let gateway: std::net::SocketAddr = "10.9.8.7:31337".parse().unwrap();
        ns::init(CANNOT_CONNECT_PORT, [gateway].into(), "0.2.164".into());
        // Earlier dials, from when there was a route, are still listed, and are
        // enough for the "port may be blocked" verdict.
        for _ in 0..ns::NAT_MIN_ATTEMPTS_FOR_VERDICT {
            ns::record_gateway_failure(gateway, ns::FailureReason::NatTraversalFailed);
        }
        ns::record_gateway_failure(
            gateway,
            ns::classify_transport_error("send to 10.9.8.7:31337 failed: network unreachable"),
        );
        let later = std::time::Instant::now() + std::time::Duration::from_secs(61);
        let html = build_status_card(&ns::snapshot_at(later));
        assert!(html.contains("has no IPv4 connection"), "{html}");
        assert!(html.contains("has only an IPv4 address"), "{html}");
        let port = CANNOT_CONNECT_PORT.to_string();
        assert!(!html.contains(&format!("UDP port <code>{port}")), "{html}");
        assert!(!html.contains("Port may be blocked"), "{html}");
    }

    /// The same with recorded events: another gateway that could not be reached
    /// at all must not bring the port advice back through the failure list.
    #[test]
    fn disconnected_version_mismatch_leaves_the_port_out_of_the_failure_list() {
        use crate::node::network_status as ns;
        let _lock = ns::lock_global_state_for_test();
        let _scope = ns::ScopedStatus::new();
        ns::init(CANNOT_CONNECT_PORT, Default::default(), "0.2.164".into());
        let unreachable = || {
            ns::record_gateway_failure(
                "10.9.8.7:31337".parse().unwrap(),
                ns::FailureReason::NatTraversalFailed,
            )
        };
        unreachable();
        let port = format!("UDP port <code>{CANNOT_CONNECT_PORT}</code>");
        assert!(build_status_card(&ns::get_snapshot()).contains(&port));
        ns::record_gateway_failure(
            "10.9.8.8:31337".parse().unwrap(),
            ns::FailureReason::VersionMismatch {
                local: "0.2.164".into(),
                gateway: "0.2.170".into(),
            },
        );
        unreachable();
        let card = build_status_card(&ns::get_snapshot());
        assert!(card.contains("Can't reach gateway"), "{card}");
        assert!(!card.contains("UDP port"), "{card}");
    }

    /// `freenet local` never joins the network: no port to open, no steps.
    #[test]
    fn local_mode_gets_no_connection_steps() {
        let mut snap = base_snapshot();
        snap.health = HealthLevel::Trouble;
        snap.listening_port = 0;
        let html = homepage_html_for(Some(snap), false);
        let (apps, diag) = apps_and_diagnostics(&html);
        for panel in [apps, diag] {
            assert!(panel.contains("runs in local mode"), "{panel}");
            assert!(!panel.contains("UDP port") && !panel.contains("Unable to connect"));
        }
    }

    /// Only the latest failures are kept, so a full record gives a lower bound.
    #[test]
    fn failure_count_is_a_lower_bound_once_the_record_is_full() {
        let max = crate::node::network_status::MAX_RECORDED_FAILURES as u32;
        let below = page_after_nat_failures(max - 1, false);
        assert!(below.contains(&format!("({} times)", max - 1)));
        for failures in [max, max + 30] {
            assert!(page_after_nat_failures(failures, false).contains(&format!("({max}+ times)")));
        }
    }

    /// In the first minute there is no red banner yet, so the advice about a
    /// port that looks blocked still has to come from the NAT line.
    #[test]
    fn connecting_node_keeps_the_port_advice_until_the_banner_gives_it() {
        let mut snap = base_snapshot();
        snap.nat_stats.attempts = crate::node::network_status::NAT_MIN_ATTEMPTS_FOR_VERDICT;
        let html = build_status_card(&Some(snap));
        assert!(!html.contains("connect-help") && html.contains("nat-advice"));
        assert!(!html.contains("are normal"), "no peers: {html}");

        // Nor is it called normal before there are enough failures to blame
        // the port.
        let mut snap = base_snapshot();
        snap.nat_stats.attempts = 1;
        assert!(!build_status_card(&Some(snap)).contains("are normal"));
    }

    /// A connected node with some failures keeps the reassurance.
    #[test]
    fn connected_node_with_some_failures_keeps_the_reassuring_note() {
        for failures in [1, 2, 5] {
            let html = page_after_nat_failures(failures, true);
            let (apps, diag) = apps_and_diagnostics(&html);
            assert!(!apps.contains("health-trouble") && !diag.contains("health-trouble"));
            assert!(diag.contains("Failed attempts are normal"), "{diag}");
            assert!(
                diag.contains(&format!("{failures} recent connection attempt(s) failed")),
                "the summary counts attempts, not lines: {diag}"
            );
        }
    }

    /// Regression: the same gateway failure was listed once per attempt.
    #[test]
    fn identical_failures_are_listed_once_with_a_count() {
        let failure = |address: &str, reason: &str| FailureSnapshot {
            address: address.parse().unwrap(),
            reason_html: reason.to_string(),
        };
        let mut snap = base_snapshot();
        snap.failures = vec![
            failure("10.0.0.1:31337", "timed out"),
            failure("10.0.0.2:31337", "timed out"),
            failure("10.0.0.1:31337", "timed out"),
            failure("10.0.0.1:31337", "refused"),
            failure("10.0.0.1:31337", "timed out"),
        ];
        let html = build_status_card(&Some(snap));
        let items: Vec<&str> = html
            .split("<li>")
            .skip(1)
            .map(|rest| rest.split("</li>").next().unwrap())
            .collect();
        assert_eq!(
            items,
            [
                "<code>10.0.0.1:31337</code> (3 times): timed out",
                "<code>10.0.0.2:31337</code>: timed out",
                "<code>10.0.0.1:31337</code>: refused",
            ],
        );
    }

    /// The telemetry request waits for a connection, then still appears.
    #[test]
    fn telemetry_prompt_waits_until_the_node_is_connected() {
        let shown = |health, open_connections| {
            let mut snap = base_snapshot();
            snap.health = health;
            snap.open_connections = open_connections;
            snap.telemetry_control.configurable = true;
            let html = homepage_html_for(Some(snap), false);
            assert!(
                html.contains(r#"id="telemetry-card""#),
                "the setting itself is always available"
            );
            html.contains(r#"id="telemetry-prompt""#)
        };
        assert!(!shown(HealthLevel::Connecting, 0));
        assert!(!shown(HealthLevel::Trouble, 0));
        assert!(
            !shown(HealthLevel::Connecting, 1),
            "the page still says it is connecting"
        );
        assert!(!shown(HealthLevel::Trouble, 1), "version mismatch");
        assert!(shown(HealthLevel::Healthy, 1));
        assert!(shown(HealthLevel::Degraded, 1));
    }

    #[test]
    fn telemetry_prompt_and_card_respect_hosted_prompted_and_restart_state() {
        let mut snap = Some(base_snapshot());
        snap.as_mut().unwrap().health = HealthLevel::Healthy;
        snap.as_mut().unwrap().open_connections = 1;
        snap.as_mut().unwrap().telemetry_control = network_status::TelemetryControlSnapshot {
            running_enabled: false,
            saved_enabled: false,
            prompted: false,
            restart_required: false,
            overridden_by_cli_or_env: false,
            configurable: true,
        };
        let prompt = cards::build_telemetry_prompt_for(&snap, false);
        assert!(
            prompt.contains("telemetry.freenet.org"),
            "prompt must name telemetry.freenet.org"
        );
        assert!(
            prompt.contains("Share telemetry"),
            "prompt must offer opt-in"
        );
        assert!(prompt.contains("Keep off"), "prompt must offer opt-out");
        assert!(
            !prompt.contains("anonymous"),
            "prompt must not call telemetry anonymous"
        );
        assert!(
            cards::build_telemetry_prompt_for(&snap, true).is_empty(),
            "hidden on hosted"
        );

        let card = cards::build_telemetry_card_for(&snap, false);
        // `dashboard-keyboard.spec.ts` has a copy of this button.
        assert!(
            card.contains(r#"telemetry-choice-btn" data-telemetry-choice="true""#),
            "{card}"
        );
        assert!(card.contains("id=\"telemetry-card\""));
        assert!(card.contains("Currently Off"));
        assert!(
            cards::build_telemetry_card_for(&snap, true).is_empty(),
            "card hidden on hosted"
        );

        // Once prompted and saved as On (pending restart): prompt hides, card asks for restart.
        {
            let t = &mut snap.as_mut().unwrap().telemetry_control;
            t.saved_enabled = true;
            t.prompted = true;
            t.restart_required = true;
        }
        assert!(cards::build_telemetry_prompt_for(&snap, false).is_empty());
        let card_restart = cards::build_telemetry_card_for(&snap, false);
        assert!(card_restart.contains("Restart Freenet to start sending telemetry"));
    }
}
