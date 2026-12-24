//! The apps the dashboard links to, and the names it shows for their contracts.
//!
//! One list serves both uses, so a contract is named in the tables exactly when
//! the Apps tab links to it.
//!
//! Names come ONLY from this list, matched on the whole contract key. Never take
//! a name from a contract's own state or web page (its `<title>`, for example):
//! anyone can publish a contract that calls itself "River Chat".

use super::*;

pub(super) struct KnownApp {
    pub(super) name: &'static str,
    /// The contract key as `ContractKey` displays it (its instance id).
    pub(super) key: &'static str,
    /// What the app does. Trusted HTML, written into the page unescaped.
    description_html: &'static str,
}

/// In the order the Apps tab lists them.
pub(super) const KNOWN_APPS: &[KnownApp] = &[
    KnownApp {
        name: "Atlas",
        key: "771DvtPMwt2PumPyrFvsz7fpvU1gogcmb5qtS1yYEEH9",
        description_html: "Search engine for sites and apps on Freenet, with recommendations.",
    },
    KnownApp {
        name: "River Chat",
        key: "raAqMhMG7KUpXBU2SxgCQ3Vh4PYjttxdSWd9ftV7RLv",
        description_html: r#"Group chat. To join the "Freenet Official" room, use the join button on the <a href="https://freenet.org/quickstart#invite-form" target="_blank" rel="noopener noreferrer">Freenet quickstart page</a> to get an invite."#,
    },
    KnownApp {
        name: "Freenet Mail",
        key: "122f6AR7PyF8d8mhczuNQM4xrLtBf5t8g2iB7PEVT7KC",
        description_html: r#"End-to-end encrypted email with no central mail server. <a href="https://github.com/freenet/mail" target="_blank" rel="noopener noreferrer">Source</a>."#,
    },
    KnownApp {
        name: "Delta",
        key: "EqJ5YpEEV3XLqEvKWLQHFhGAac2qXzSUoE6k2zbdnXBr",
        description_html: "Build and publish your own website on Freenet.",
    },
    KnownApp {
        name: "Ghostkey Identity Vault",
        key: "DLog47hEsrtuGT4N5XCeMBG45m4n1aWM89tBZXue2E1N",
        description_html: "Stores your Ghost Keys: anonymous identities, each backed by a donation to Freenet.",
    },
    KnownApp {
        name: "freenet.org",
        key: "E4m5WbaC4cdbpDjL82WfYUnrM9iMnfaaN8Tsn7UHPMjZ",
        description_html: "A copy of the freenet.org website, served from Freenet.",
    },
];

/// The built-in name for the contract with exactly this key.
pub(super) fn known_app_name(key: &str) -> Option<&'static str> {
    KNOWN_APPS
        .iter()
        .find(|app| app.key == key)
        .map(|app| app.name)
}

/// The app list on the Apps tab.
pub(super) fn app_list_html() -> String {
    let mut html = String::from(r#"<ul class="app-list">"#);
    for app in KNOWN_APPS {
        html.push_str(&format!(
            r#"
                    <li>
                        <a class="app-name" href="/v1/contract/web/{key}/">{name} <span aria-hidden="true">&rarr;</span></a>
                        <p class="note">{description}</p>
                    </li>"#,
            key = app.key,
            name = html_escape(app.name),
            description = app.description_html,
        ));
    }
    html.push_str(
        "
                </ul>",
    );
    html
}

/// The name to put before a contract's key, or nothing for an unknown contract.
pub(super) fn known_name_html(key: &str) -> String {
    known_app_name(key)
        .map(|name| format!(r#"<span class="known-name">{}</span> "#, html_escape(name)))
        .unwrap_or_default()
}

/// A contract's shortened key, after its name when it is a known app. The name
/// is ordinary cell text, so a table's filter box (Subscribed has one, Hosted
/// does not) matches it.
pub(super) fn named_key_html(key: &str, key_short: &str) -> String {
    format!(
        "{}<code>{}</code>",
        known_name_html(key),
        html_escape(key_short)
    )
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::str::FromStr;

    use freenet_stdlib::prelude::ContractInstanceId;

    use super::contract_detail::contract_detail_html_from;
    use super::*;
    use crate::node::network_status::{
        ContractSnapshot, HostedContractEntry, HostingSnapshot, NetworkStatusSnapshot,
    };

    const RIVER: &str = "raAqMhMG7KUpXBU2SxgCQ3Vh4PYjttxdSWd9ftV7RLv";
    /// Differs from River's key only in the last character, so the shortened
    /// key on the page is identical.
    const RIVER_LOOKALIKE: &str = "raAqMhMG7KUpXBU2SxgCQ3Vh4PYjttxdSWd9ftV7RLw";

    fn short(key: &str) -> String {
        format!("{}...", key.chars().take(12).collect::<String>())
    }

    fn subscribed(key: &str) -> ContractSnapshot {
        ContractSnapshot {
            key_short: short(key),
            key_full: key.to_string(),
            instance_id: key.to_string(),
            subscribed_secs: 60,
            last_updated_secs: Some(2),
            is_receiving_updates: true,
            in_use: true,
        }
    }

    fn hosted(key: &str) -> HostedContractEntry {
        HostedContractEntry {
            key_short: short(key),
            key_full: key.to_string(),
            size_bytes: 1024,
            read_count: 1,
            recency_seq: 1,
            eviction_eligible: false,
        }
    }

    fn snap_with(
        contracts: Vec<ContractSnapshot>,
        hosted: Vec<HostedContractEntry>,
    ) -> Option<NetworkStatusSnapshot> {
        let mut snap = super::super::tests::base_snapshot();
        snap.open_connections = 1;
        snap.contracts = contracts;
        snap.hosting = HostingSnapshot {
            contract_count: hosted.len() as u64,
            contracts: hosted,
            ..Default::default()
        };
        Some(snap)
    }

    /// The one `<tr>` that holds `key`.
    fn row_of<'a>(html: &'a str, key: &str) -> &'a str {
        let needle = format!("href=\"/contract/{key}\"");
        html.split("<tr>")
            .find(|row| row.contains(&needle))
            .unwrap_or_else(|| panic!("no row for {key} in:\n{html}"))
    }

    #[test]
    fn known_apps_are_well_formed_and_distinct() {
        let mut names = HashSet::new();
        let mut keys = HashSet::new();
        for app in KNOWN_APPS {
            // A key that is not in the form `ContractKey` displays would still
            // open the app but would never match a table row.
            let id = ContractInstanceId::from_str(app.key).expect("a valid contract key");
            assert_eq!(id.to_string(), app.key, "{}", app.name);
            assert!(names.insert(app.name), "duplicate name {}", app.name);
            assert!(keys.insert(app.key), "duplicate key {}", app.key);
            assert!(!app.description_html.is_empty(), "{}", app.name);
            assert!(!app.description_html.contains('\u{2014}'), "{}", app.name);
        }
    }

    #[test]
    fn apps_card_lists_every_known_app_with_link_then_description() {
        for is_hosted in [false, true] {
            let html = homepage_html_for(snap_with(vec![], vec![]), is_hosted);
            assert!(html.contains("<h2>Apps</h2>"));
            assert!(!html.contains("Freenet Links"));
            let list = html
                .split(r#"<ul class="app-list">"#)
                .nth(1)
                .and_then(|rest| rest.split("</ul>").next())
                .expect("the app list");
            let items: Vec<&str> = list.split("<li>").skip(1).collect();
            assert_eq!(items.len(), KNOWN_APPS.len());
            for (item, app) in items.iter().zip(KNOWN_APPS) {
                let link = item
                    .find(&format!(
                        r#"<a class="app-name" href="/v1/contract/web/{}/">{}"#,
                        app.key, app.name
                    ))
                    .unwrap_or_else(|| panic!("{} must link to its app: {item}", app.name));
                let description = item
                    .find(app.description_html)
                    .unwrap_or_else(|| panic!("{} needs its description: {item}", app.name));
                assert!(link < description);
            }
        }
    }

    #[test]
    fn river_says_what_it_is_before_how_to_get_an_invite() {
        let river = KNOWN_APPS.iter().find(|app| app.key == RIVER).unwrap();
        assert!(river.description_html.starts_with("Group chat."));
        assert!(river.description_html.contains("invite"));
    }

    #[test]
    fn subscribed_and_hosted_rows_name_every_known_app_beside_its_key() {
        let snap = snap_with(
            KNOWN_APPS.iter().map(|app| subscribed(app.key)).collect(),
            KNOWN_APPS.iter().map(|app| hosted(app.key)).collect(),
        );
        for html in [build_contracts_card(&snap), build_hosting_card(&snap)] {
            for app in KNOWN_APPS {
                let expected = format!(
                    r#"<a href="/contract/{}" class="key-link"><span class="known-name">{}</span> <code>{}</code></a>"#,
                    app.key,
                    app.name,
                    short(app.key)
                );
                assert!(row_of(&html, app.key).contains(&expected), "{html}");
            }
        }
    }

    #[test]
    fn a_contract_that_is_not_in_the_list_gets_no_name() {
        assert_eq!(short(RIVER), short(RIVER_LOOKALIKE));
        let snap = snap_with(
            vec![subscribed(RIVER), subscribed(RIVER_LOOKALIKE)],
            vec![hosted(RIVER), hosted(RIVER_LOOKALIKE)],
        );
        for html in [build_contracts_card(&snap), build_hosting_card(&snap)] {
            assert!(row_of(&html, RIVER).contains("River Chat"));
            let other = row_of(&html, RIVER_LOOKALIKE);
            assert!(!other.contains("River Chat") && !other.contains("known-name"));
        }
        let page = contract_detail_html_from(&snap, RIVER_LOOKALIKE, false, None);
        assert!(page.contains(RIVER_LOOKALIKE));
        assert!(!page.contains("River Chat") && !page.contains(r#"class="known-name""#));
    }

    #[test]
    fn known_app_name_needs_the_whole_key() {
        assert_eq!(known_app_name(RIVER), Some("River Chat"));
        for key in ["", &RIVER[..12], RIVER_LOOKALIKE, &RIVER.to_lowercase()] {
            assert_eq!(known_app_name(key), None, "{key:?}");
        }
    }

    /// The hosted table is cut to its first 20 rows and an app can rank
    /// anywhere, so without an exception the cut could drop it.
    #[test]
    fn hosted_table_keeps_known_apps_past_the_row_limit() {
        let mut rows: Vec<_> = (0..30).map(|i| hosted(&format!("OTHER{i:02}"))).collect();
        rows.push(hosted(RIVER));
        let html = build_hosting_card(&snap_with(vec![], rows));
        assert!(row_of(&html, RIVER).contains("River Chat"));
        assert!(html.contains("/contract/OTHER19\"") && !html.contains("/contract/OTHER20\""));
        assert!(html.contains("Showing 20 of 31 hosted contracts"), "{html}");
        assert!(html.contains("plus 1 from the Apps tab"), "{html}");
    }

    /// The badge belongs to the first evictable row in the full order, which
    /// here is an app listed only because of the exception.
    #[test]
    fn next_to_evict_badge_follows_an_app_past_the_row_limit() {
        let mut rows: Vec<_> = (0..30).map(|i| hosted(&format!("OTHER{i:02}"))).collect();
        rows.push(hosted(RIVER));
        rows[30].eviction_eligible = true;
        let html = build_hosting_card(&snap_with(vec![], rows));
        assert_eq!(html.matches(">next to evict<").count(), 1);
        assert!(row_of(&html, RIVER).contains(">next to evict<"));
    }

    #[test]
    fn hosted_table_footer_mentions_the_apps_only_when_it_added_some() {
        // River is inside the first 20 here, so no row was added for it.
        let mut rows = vec![hosted(RIVER)];
        rows.extend((0..30).map(|i| hosted(&format!("OTHER{i:02}"))));
        let html = build_hosting_card(&snap_with(vec![], rows));
        assert_eq!(html.matches("class=\"key-link\"").count(), 20);
        assert!(html.contains("Showing 20 of 31 hosted contracts"));
        assert!(!html.contains("from the Apps tab"));

        // Every contract is listed: nothing was cut, so there is no footer.
        let mut rows: Vec<_> = (0..20).map(|i| hosted(&format!("OTHER{i:02}"))).collect();
        rows.push(hosted(RIVER));
        let html = build_hosting_card(&snap_with(vec![], rows));
        assert_eq!(html.matches("class=\"key-link\"").count(), 21);
        assert!(!html.contains("from the Apps tab"), "{html}");
    }

    #[test]
    fn contract_page_names_a_known_app_and_links_to_it() {
        for snap in [
            snap_with(vec![subscribed(RIVER)], vec![]),
            snap_with(vec![], vec![hosted(RIVER)]),
        ] {
            let html = contract_detail_html_from(&snap, RIVER, false, None);
            let key = short(RIVER);
            assert!(
                html.contains(&format!(
                    "<title>Contract River Chat {key} | Freenet</title>"
                )),
                "{html}"
            );
            assert!(html.contains(&format!(
                r#"<span class="header-addr">River Chat {key}</span>"#
            )));
            assert!(html.contains(&format!(
                r#"<span class="known-name">River Chat</span> <code>{key}</code>"#
            )));
            assert!(html.contains(&format!(
                r#"<a class="app-open" href="/v1/contract/web/{RIVER}/">Open River Chat</a>"#
            )));
        }
    }

    /// A node that does not hold River still says which app the key is.
    #[test]
    fn contract_not_found_page_names_a_known_app() {
        let page = |key| contract_detail_html_from(&snap_with(vec![], vec![]), key, false, None);
        let html = page(RIVER);
        assert!(html.contains("Contract Not Found"));
        assert!(html.contains(&format!(
            r#"<span class="known-name">River Chat</span> <code class="key-wrap">{RIVER}</code>"#
        )));
        assert!(!page(RIVER_LOOKALIKE).contains("River Chat"));
    }

    /// `dashboard-apps.spec.ts` filters rows it injects itself. Keep that row
    /// the same as the one the node renders.
    #[test]
    fn playwright_row_matches_the_rendered_row() {
        let spec = include_str!("../../../tests/playwright/tests/dashboard-apps.spec.ts");
        let html = build_contracts_card(&snap_with(vec![subscribed(RIVER)], vec![]));
        let cell = row_of(&html, RIVER).split("</td>").next().unwrap();
        assert!(spec.contains(&format!("'{cell}</td>'")), "{cell}");
    }
}
