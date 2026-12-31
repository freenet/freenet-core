//! The pages a moved website leaves at its old address.

use std::io::Read;

use freenet_stdlib::prelude::ContractInstanceId;

/// Same script as `moved.html` in freenet's browser-test fixture, which explains
/// it and tests it in browsers.
const PAGE: &str = include_str!("../../resources/moved.html");

/// A `.tar.xz` website with a forwarding page for the start page and for every
/// other HTML page of `new_site`, a `.tar.xz` too.
pub(super) fn forwarding_site(
    new_site: &[u8],
    new_address: &ContractInstanceId,
) -> anyhow::Result<(Vec<u8>, usize)> {
    let pages = html_pages(new_site)?;
    let mut tar = tar::Builder::new(Vec::new());
    for page in &pages {
        let body = forwarding_page(new_address, page);
        let mut header = tar::Header::new_gnu();
        header.set_mode(0o644);
        header.set_size(body.len() as u64);
        tar.append_data(&mut header, page, body.as_bytes())?;
    }
    Ok((super::compress(&tar.into_inner()?)?, pages.len()))
}

/// Paths of the HTML files, sorted, always with `index.html`.
fn html_pages(site: &[u8]) -> anyhow::Result<Vec<String>> {
    let mut tar = Vec::new();
    xz2::read::XzDecoder::new(site)
        .take(freenet::server::MAX_DECOMPRESSED_STREAM_BYTES)
        .read_to_end(&mut tar)?;
    let mut pages = std::collections::BTreeSet::from(["index.html".to_string()]);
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
    Ok(pages.into_iter().collect())
}

fn forwarding_page(new_address: &ContractInstanceId, page: &str) -> String {
    let path = if page == "index.html" { "" } else { page };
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
        let mut tar = tar::Builder::new(Vec::new());
        for name in [
            "./index.html",
            "a/it's \"<x>\".html",
            "b/index.HTM",
            "app.js",
        ] {
            let mut header = tar::Header::new_gnu();
            header.set_size(0);
            header.set_mode(0o644);
            tar.append_data(&mut header, name, &b""[..]).unwrap();
        }
        let site = super::super::compress(&tar.into_inner().unwrap()).unwrap();
        let id = ContractInstanceId::new([7; 32]);

        let (forwarding, count) = forwarding_site(&site, &id).unwrap();
        assert_eq!(count, 3);
        assert_eq!(
            html_pages(&forwarding).unwrap(),
            ["a/it's \"<x>\".html", "b/index.HTM", "index.html"]
        );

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
