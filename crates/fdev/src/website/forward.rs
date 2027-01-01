//! The pages a moved website leaves at its old address.

use std::collections::BTreeSet;
use std::io::Read;
use std::path::Path;

use freenet_stdlib::prelude::ContractInstanceId;

const START_PAGE: &str = "index.html";

/// Same script as `moved.html` in freenet's browser-test fixture, which explains
/// it and tests it in browsers.
const PAGE: &str = include_str!("../../resources/moved.html");

/// A website of forwarding pages, one for every HTML page of `old_site` and
/// `new_site`. A page that the new site does not have forwards to its start page.
/// All three are `.tar.xz` archives.
pub(super) fn forwarding_site(
    old_site: &[u8],
    new_site: &[u8],
    new_address: &ContractInstanceId,
) -> anyhow::Result<(Vec<u8>, usize)> {
    let new_pages = html_pages(new_site)?;
    let pages: BTreeSet<String> = html_pages(old_site)?.union(&new_pages).cloned().collect();
    let mut tar = tar::Builder::new(Vec::new());
    for page in &pages {
        let target = if new_pages.contains(page) {
            page
        } else {
            START_PAGE
        };
        let body = forwarding_page(new_address, target);
        let mut header = tar::Header::new_gnu();
        header.set_mode(0o644);
        header.set_size(body.len() as u64);
        tar.append_data(&mut header, page, body.as_bytes())?;
    }
    let tar = tar.into_inner()?;
    // Two sites that nodes open can add up to one that they refuse, and with
    // `--final` it could never be replaced.
    super::ensure_archive_within_unpack_limits(&tar, Path::new("The forwarding website"))?;
    Ok((super::compress(&tar)?, pages.len()))
}

/// Paths of the HTML files, always with [`START_PAGE`].
fn html_pages(site: &[u8]) -> anyhow::Result<BTreeSet<String>> {
    let mut tar = Vec::new();
    xz2::read::XzDecoder::new(site)
        .take(freenet::server::MAX_DECOMPRESSED_STREAM_BYTES)
        .read_to_end(&mut tar)?;
    let mut pages = BTreeSet::from([START_PAGE.to_string()]);
    for entry in tar::Archive::new(tar.as_slice()).entries()? {
        let entry = entry?;
        let path = entry.path()?;
        // A name that is not UTF-8 cannot be in a link.
        let Some(path) = path.to_str().map(|p| p.trim_start_matches("./")) else {
            continue;
        };
        let lower = path.to_ascii_lowercase();
        if entry.header().entry_type().is_file()
            && (lower.ends_with(".html") || lower.ends_with(".htm"))
        {
            pages.insert(path.to_string());
        }
    }
    Ok(pages)
}

fn forwarding_page(new_address: &ContractInstanceId, page: &str) -> String {
    let path = if page == START_PAGE { "" } else { page };
    PAGE.replace("{{NEW_ID}}", &new_address.to_string())
        .replace("{{PAGE}}", &percent_encode(path))
}

/// Escapes everything but `/` and what a URL never escapes, so the result is
/// also safe inside HTML and JavaScript quotes.
fn percent_encode(path: &str) -> String {
    let mut out = String::with_capacity(path.len());
    for b in path.bytes() {
        if b.is_ascii_alphanumeric() || b"/-._~".contains(&b) {
            out.push(b.into());
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const FIXTURE: &str = include_str!("../../../core/tests/playwright/fixture-webapp/moved.html");

    fn script(page: &str) -> String {
        let start = page.find("<script>").unwrap();
        let end = page.find("</script>").unwrap();
        page[start..end].to_string()
    }

    /// The browser tests run the fixture, so they say nothing about the page that
    /// is published unless the two have the same script.
    #[test]
    fn the_published_page_has_the_script_that_the_browser_tests_run() {
        let fixture = script(FIXTURE)
            .replace(
                "  // TEST ONLY: a real page has its new contract id here.\n",
                "",
            )
            .replace(
                "var NEW_ID = new URLSearchParams(location.search).get('to') || '';",
                "var NEW_ID = '{{NEW_ID}}';",
            )
            .replace("var PAGE = '';", "var PAGE = '{{PAGE}}';");
        assert_eq!(fixture, script(PAGE));
    }

    #[test]
    fn every_html_page_forwards_to_its_own_path() {
        let site = |names: &[&str]| {
            let mut tar = tar::Builder::new(Vec::new());
            for name in names {
                let mut header = tar::Header::new_gnu();
                header.set_size(0);
                header.set_mode(0o644);
                tar.append_data(&mut header, name, &b""[..]).unwrap();
            }
            super::super::compress(&tar.into_inner().unwrap()).unwrap()
        };
        let old = site(&["./index.html", "gone.html", "app.js"]);
        let new = site(&[
            "./index.html",
            "a/it's \"<x>\".html",
            "b/index.HTM",
            "app.js",
        ]);
        let id = ContractInstanceId::new([7; 32]);

        let (forwarding, count) = forwarding_site(&old, &new, &id).unwrap();
        assert_eq!(count, 4);
        let pages = html_pages(&forwarding).unwrap();
        assert_eq!(
            pages.iter().collect::<Vec<_>>(),
            [
                "a/it's \"<x>\".html",
                "b/index.HTM",
                "gone.html",
                "index.html"
            ]
        );
        // Forwarding again, as `--final` does, gives the same pages.
        let again = forwarding_site(&forwarding, &new, &id).unwrap().0;
        assert_eq!(again, forwarding);
        let mut tar = Vec::new();
        xz2::read::XzDecoder::new(forwarding.as_slice())
            .read_to_end(&mut tar)
            .unwrap();
        let tar = String::from_utf8_lossy(&tar).into_owned();
        assert_eq!(
            tar.matches("var PAGE = '';").count(),
            2,
            "gone.html, index.html"
        );

        // A file in one site and a folder in the other: nodes would refuse both.
        let clash = forwarding_site(&site(&["a.html"]), &site(&["a.html/b.html"]), &id);
        let e = clash.unwrap_err().to_string();
        assert!(e.contains("conflicts with an earlier entry"), "{e}");

        let start = forwarding_page(&id, "index.html");
        assert!(start.contains(&format!("var NEW_ID = '{id}';")), "{start}");
        assert!(start.contains("var PAGE = '';"), "{start}");
        let nested = forwarding_page(&id, "a/it's \"<x>\".html");
        let escaped = "a/it%27s%20%22%3Cx%3E%22.html";
        assert!(nested.contains(&format!("var PAGE = '{escaped}';")));
        assert!(nested.contains(&format!("href=\"/v1/contract/web/{id}/{escaped}\"")));
        assert!(!nested.contains("{{"), "{nested}");
    }
}
