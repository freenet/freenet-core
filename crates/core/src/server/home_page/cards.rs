use super::known_apps::{known_app_name, named_key_html};
use super::*;
use crate::transport::bandwidth_history::RateSample;

/// Format a success share so the ROUNDING never asserts something false.
///
/// `{:.0}` alone renders 199/200 as "100%" and 1/200 as "0%". Both are lies of
/// exactly the kind this panel exists to remove: "100% answered" when a
/// request failed is the same shape of absolute, unearned claim as "Node is
/// healthy" was. An operator reading 100% will stop looking.
///
/// So the two absolute values are reserved for the cases that genuinely earn
/// them, and the bands next to them say which side of the boundary they are
/// on rather than rounding across it.
fn answered_share(ok: u32, total: u32) -> String {
    // Defence in depth. The only caller gates on `total >= MIN_SAMPLE`, so
    // zero cannot reach here today, but without this the `ok == total` arm
    // below would answer "100%" for nothing at all, which is the worst
    // possible wrong answer from a panel whose entire purpose is not
    // overstating success. A future caller that forgets the guard should get
    // an honest dash, not a perfect score.
    if total == 0 {
        return "-".to_string();
    }
    if ok == total {
        return "100%".to_string();
    }
    if ok == 0 {
        return "0%".to_string();
    }
    // Inspect what would ACTUALLY be displayed rather than reasoning about
    // where the boundary falls. Comparing against 99.5 / 0.5 by hand gets the
    // exact-half case wrong: 1 of 200 is precisely 0.5%, and Rust's `{:.0}`
    // rounds half to even, so it renders "0" while a hand-written `pct < 0.5`
    // does not catch it. Formatting first removes the second guess.
    let pct = (ok as f64 / total as f64) * 100.0;
    let rendered = format!("{pct:.0}");
    match rendered.as_str() {
        // Would display as an absolute, but the counts say otherwise.
        "100" => ">99%".to_string(),
        "0" => "<1%".to_string(),
        other => format!("{other}%"),
    }
}

/// Contracts read successfully, as a measured rate rather than a verdict.
///
/// Deliberately reports the LIFETIME rate with the period it covers, not a
/// recent window, and that is a data constraint rather than a shortcut.
/// Measured on three live nodes: a hosted-mode peer did 101 GETs in 17h55m
/// (~5.6/hour), a gateway 7 in 28m (~15/hour), and a third none at all. A
/// fifteen-minute window would hold one to four requests, and even an hour
/// holds about six, where a single failure moves the number seventeen points.
/// A window short enough to mean "now" is empty almost all the time, so it
/// would report nothing far more often than it reported anything.
///
/// The cost of using lifetime is real and worth naming: a node broken early
/// and fine since shows a blended figure. The uptime is printed alongside so
/// the reader can see what the number covers, and `record_op_result` keeps no
/// history that would allow better.
fn build_get_success_line(snap: &network_status::NetworkStatusSnapshot) -> String {
    let (ok, failed) = snap.op_stats.gets;
    let total = ok.saturating_add(failed);
    let period = format_duration(snap.elapsed_secs);

    // Below this, a percentage is theatre: at one or two requests it swings by
    // fifty points per outcome. Show the counts and say why there is no rate,
    // rather than printing a number that looks like a measurement.
    const MIN_SAMPLE: u32 = 20;

    let body = if total == 0 {
        "<span class=\"gsr-none\">none yet</span>".to_string()
    } else if total < MIN_SAMPLE {
        format!(
            r#"<span class="gsr-none">too few to rate</span> <span class="gsr-detail">{ok} of {total} answered in {period}</span>"#
        )
    } else {
        format!(
            r#"<span class="gsr-value">{share} answered</span> <span class="gsr-detail">{ok} of {total} &middot; since start {period}</span>"#,
            share = answered_share(ok, total),
        )
    };

    // A caveat that is always shown, never conditional on the number being
    // low. Two reasons it has to be visible rather than a tooltip.
    //
    // First, an unanswered GET is frequently the NETWORK failing to route,
    // not this node failing to serve: dead-ends dominate the not-found mode
    // today. A bare "GET success 1%" invites the operator to conclude their
    // own node is broken and report it, which is a support burden built out
    // of our own phrasing.
    //
    // Second, showing the caveat only when the figure looks bad would be a
    // threshold in disguise, and choosing that threshold is exactly the
    // judgement this panel exists to avoid making. So it is unconditional,
    // and it says "not by itself" rather than "not your fault", because on a
    // node with no connections it genuinely is this node.
    // Plain text, not a <span>. An earlier draft wrapped this in
    // `class="gsr-caveat"`, which no stylesheet rule ever matched. A dead
    // class name reads as if it carries styling and invites someone to
    // "restore" formatting that never existed. The wrapping <p> is styled.
    let caveat = "Unanswered includes requests the network could not route, so a low share does not by itself mean this node is faulty.";

    format!(
        r#"<p class="get-success-rate" title="Of the GET requests this node has issued, the share that came back with contract state, over the whole time it has been running. Not a recent window: peers issue only a handful of GETs an hour, so a short window would nearly always be empty. A request that dead-ends in the network counts as unanswered.">
            <span class="gsr-label">GET requests</span> {body}
        </p>
        <p class="get-success-caveat">{caveat}</p>"#
    )
}

/// Shared check for whether any recorded gateway failure is a version mismatch,
/// used by both the Diagnostics status card and the Apps tab status notice.
pub(super) fn has_version_mismatch(snap: &network_status::NetworkStatusSnapshot) -> bool {
    snap.failures
        .iter()
        .any(|f| f.reason_html.contains("Version mismatch"))
}

/// How many connection attempts have failed, for a node with no connections.
fn failed_connections_line(snap: &network_status::NetworkStatusSnapshot) -> String {
    let failed = snap.connection_attempts;
    let attempts_have = if failed == 1 {
        "attempt has"
    } else {
        "attempts have"
    };
    format!(
        r#"<p class="attempts">{failed} connection {attempts_have} failed since this node started {elapsed} ago. Retrying...</p>"#,
        elapsed = format_duration(snap.elapsed_secs),
    )
}

/// What the red banner says, on both the Apps and the Diagnostics tab: one
/// cause and what to do about it.
pub(super) fn trouble_help_html(snap: &network_status::NetworkStatusSnapshot) -> String {
    if has_version_mismatch(snap) {
        return "<span>Version mismatch: this Freenet is older than the network needs. It normally updates itself; to update now, run freenet update, or download the latest from freenet.org.</span>".to_string();
    }
    if snap.listening_port == 0 {
        // `freenet local`: there is no connection to fix.
        return "<span>This node runs in local mode, so it does not connect to other peers.</span>"
            .to_string();
    }
    if snap.needs_missing_ipv4 {
        // Being offline looks the same from here, hence the first step.
        return r#"<div class="connect-help">
            <strong>Unable to connect to Freenet.</strong> This computer has no IPv4 connection, and every Freenet gateway it knows has only an IPv4 address.
            <ol>
                <li>Check that this computer is online.</li>
                <li>If your network has only IPv6, ask your internet provider for IPv4 access, or use a VPN that provides it. Changing your firewall or forwarding a port will not help.</li>
            </ol>
            Freenet keeps trying to connect in the meantime.
        </div>"#
            .to_string();
    }
    // The steps run from the quickest check to the most work.
    format!(
        r#"<div class="connect-help">
            <strong>Unable to connect to Freenet.</strong> Your internet connection may be down, or something may be blocking UDP port <code>{port}</code>. Try these in order:
            <ol>
                <li>Check that this computer is online.</li>
                <li>Allow Freenet to use UDP port <code>{port}</code> in this computer's firewall.</li>
                <li>Forward UDP port <code>{port}</code> to this computer on your router.</li>
            </ol>
            Freenet keeps trying to connect in the meantime.
        </div>"#,
        port = snap.listening_port,
    )
}

pub fn build_status_card(snap: &Option<network_status::NetworkStatusSnapshot>) -> String {
    let Some(snap) = snap else {
        return r#"<div class="card">
            <h2>Connection Status</h2>
            <div class="status-row"><span class="dot dot-yellow"></span> Starting up...</div>
            <div class="spinner"></div>
        </div>"#
            .to_string();
    };

    // Health banner: the primary "everything looks good" indicator
    let health_banner = match snap.health {
        network_status::HealthLevel::Healthy => {
            // Deliberately NOT a verdict. This used to read "Node is healthy",
            // with a tick, on the strength of four connectivity inputs that
            // say nothing about whether the node can actually serve reads:
            // four live v0.2.128 peers displayed it while answering between
            // 1.3% and 89% of their GETs (#5370).
            //
            // A verdict is an assertion, and asserting things that are not
            // true is this page's recurring failure. State the connection
            // count, which is a fact, and let the measured GET rate below
            // speak for whether the node is working.
            let n = snap.open_connections;
            let label = if n == 1 { "peer" } else { "peers" };
            format!(
                r#"<div class="health-banner health-good">
                    <span class="health-icon">&#x25CF;</span>
                    <span>Connected to {n} {label}</span>
                </div>"#,
            )
        }
        network_status::HealthLevel::Degraded => {
            let detail = if snap.gateway_only_persisting {
                "Only connected to gateways: no peer-to-peer connections yet"
            } else {
                "Connected but NAT traversal is failing"
            };
            format!(
                r#"<div class="health-banner health-degraded">
                    <span class="health-icon">&#x26A0;</span>
                    <span>{detail}</span>
                </div>"#,
            )
        }
        network_status::HealthLevel::Connecting => r#"<div class="health-banner health-connecting">
                <span class="health-icon">&#x231B;</span>
                <span>Connecting to the network...</span>
            </div>"#
            .to_string(),
        network_status::HealthLevel::Trouble => {
            let detail = trouble_help_html(snap);
            format!(
                r#"<div class="health-banner health-trouble">
                    <span class="health-icon">&#x2716;</span>
                    {detail}
                </div>"#,
            )
        }
    };

    // Contract-compile isolation the operator chose is not running: the node
    // compiles contract code without its hard limits. Said on the page so it is
    // not found only in a log. A node that cannot run the DEFAULT mode (a small
    // or unreadable memory limit) gets no banner: it asked for nothing, and the
    // `compile_isolation_degraded` gauge and one log warning still record it.
    let health_banner = if snap.compile_isolation_degraded && snap.compile_isolation_explicit {
        format!(
            r#"{health_banner}<div class="health-banner health-degraded">
                    <span class="health-icon">&#x26A0;</span>
                    <span>Compile isolation is requested but not running on this node (see the log); contract code is compiled without its CPU and memory limits</span>
                </div>"#,
        )
    } else {
        health_banner
    };

    // Isolation is running, but too little memory is left under the service limit
    // to start a checking worker: new contract code is refused for now (nothing is
    // compiled unchecked) and the next compile with headroom clears this.
    let health_banner = if snap.compile_isolation_refusing_for_memory {
        format!(
            r#"{health_banner}<div class="health-banner health-degraded">
                    <span class="health-icon">&#x26A0;</span>
                    <span>Compile isolation is running, but this node is short of memory under its service limit: new contract code is being refused for now and can be retried later</span>
                </div>"#,
        )
    } else {
        health_banner
    };

    let get_success = build_get_success_line(snap);

    // External address info (shown once discovered via NAT traversal)
    let external_addr_html = if let Some(addr) = snap.external_address {
        format!(
            r#"<p class="external-addr">External address: <code>{ip}</code>, UDP port: <code>{port}</code></p><p class="muted-hint">Peers you connect to can see your IP address, and the Peers list below shows theirs. Freenet is not an anonymity network. <a href="https://freenet.org/about/faq/#does-freenet-provide-anonymity-like-tor-or-i2p" target="_blank" rel="noopener noreferrer">Learn more</a>.</p>"#,
            ip = addr.ip(),
            port = addr.port(),
        )
    } else if snap.open_connections > 0 {
        r#"<p class="external-addr muted">External address: discovering...</p>"#.to_string()
    } else {
        String::new()
    };

    // The only two tiles in this card. Every other counter lives in the "More
    // counters" card (`build_counters_card`), so a node owner reads the state
    // of the node here without wading through internals (#6927).
    let ring_stats_html = format!(
        r#"<div class="metrics-row">
            <div class="metric-tile">
                <span class="metric-value">{conns}</span>
                <span class="metric-label">Peers</span>
            </div>
            <div class="metric-tile">
                <span class="metric-value">{hosted}</span>
                <span class="metric-label">Contracts hosted</span>
            </div>
        </div>"#,
        // The banner's number, so the card never gives two peer counts. The ring
        // count leaves out connections with no place in the ring yet, and is in
        // "More counters".
        conns = snap.open_connections,
        hosted = snap.ring_stats.hosted_contracts,
    );

    let counter_notes_html = build_counter_notes(snap);

    let spinner = if snap.open_connections == 0 {
        r#"<div class="spinner"></div>"#
    } else {
        ""
    };

    // Gateway-only warning (only when not connected to any peers). Gated on
    // the state having PERSISTED: every node is gateway-only for a while after
    // it joins, and diagnosing a firewall fault on a node that simply has not
    // finished connecting is a false alarm shown to every new user.
    let gateway_warning = if snap.gateway_only_persisting {
        format!(
            r#"<div class="warning">
                <strong>Firewall likely blocking incoming connections</strong> on UDP port <code>{port}</code>.
                <ul>
                    <li>Configure your router to forward UDP port <code>{port}</code> to this computer.</li>
                    <li>Check that no software firewall (ufw, iptables, Windows Defender) is blocking Freenet.</li>
                </ul>
            </div>"#,
            port = snap.listening_port
        )
    } else {
        String::new()
    };

    // Only the verdict that the port looks blocked belongs in this card. The
    // ordinary hole-punching counts are in the "More counters" card.
    // `looks_blocked`, not "no successes yet": single attempts fail routinely,
    // so one or two failures are not a verdict on the port.
    let nat_html = if snap.nat_stats.looks_blocked() {
        // With no peers the red banner gives the cause and the steps, so this
        // line must not add its own advice, nor blame the port when the cause
        // is a version mismatch or missing IPv4.
        let disconnected = snap.open_connections == 0;
        let banner_gives_steps =
            disconnected && matches!(snap.health, network_status::HealthLevel::Trouble);
        let verdict = if snap.nat_stats.recent_attempts > 0
            && snap.nat_stats.recent_successes == 0
            && !(disconnected && (has_version_mismatch(snap) || snap.needs_missing_ipv4))
        {
            r#" <span class="nat-verdict nat-verdict-bad">Port may be blocked</span>"#
        } else {
            ""
        };
        // `gateway_warning` above already says which port to forward.
        let extra = if snap.gateway_only_persisting || banner_gives_steps {
            String::new()
        } else {
            format!(
                r#"<p class="nat-advice">All NAT traversal attempts have failed. Try forwarding UDP port <code>{}</code> on your router.</p>"#,
                snap.listening_port
            )
        };
        format!(
            r#"<p class="nat-stat nat-fail">NAT hole punching: {counts}{verdict}</p>{extra}"#,
            counts = nat_counts(&snap.nat_stats),
        )
    } else {
        String::new()
    };

    // Prominent when the node is disconnected or in trouble (version mismatch,
    // gateway-only or blocked NAT): the failures are then something to act on. Ordinary ones
    // are listed in the "More counters" card.
    let failures_html = if failures_are_ordinary(snap) {
        String::new()
    } else if !snap.failures.is_empty() {
        let attempts_line = if snap.open_connections == 0 {
            failed_connections_line(snap)
        } else {
            String::new()
        };
        format!(
            r#"<div class="diagnostics">
                <h3>Connection Issues</h3>
                <ul>{items}</ul>
                {attempts_line}
            </div>"#,
            items = failure_items(snap),
        )
    } else if snap.open_connections == 0 && snap.connection_attempts > 0 {
        failed_connections_line(snap)
    } else {
        String::new()
    };

    format!(
        r#"<div class="card">
            <div class="card-header"><h2>Connection Status</h2><a class="card-link" href="/routing">Routing model &rarr;</a></div>
            {health_banner}
            {get_success}
            {ring_stats_html}
            {counter_notes_html}
            {external_addr_html}
            {spinner}
            {gateway_warning}
            {nat_html}
            {failures_html}
        </div>"#,
        health_banner = health_banner,
        get_success = get_success,
        ring_stats_html = ring_stats_html,
        counter_notes_html = counter_notes_html,
        external_addr_html = external_addr_html,
        spinner = spinner,
        gateway_warning = gateway_warning,
        nat_html = nat_html,
        failures_html = failures_html,
    )
}

/// Hole-punching results as text, e.g. "31/71 successful (4/10 recent)".
fn nat_counts(nat: &network_status::NatStatsSnapshot) -> String {
    let mut counts = format!("{}/{} successful", nat.successes, nat.attempts);
    if nat.recent_attempts > 0 {
        // Infallible: writing to a String cannot fail.
        write!(
            counts,
            " ({}/{} recent)",
            nat.recent_successes, nat.recent_attempts
        )
        .unwrap();
    }
    counts
}

/// Whether failed connections are normal churn on this node: it is connected
/// and has no version mismatch, persisting gateway-only or blocked-NAT state.
/// Calling failures normal beside one of those warnings contradicts it.
fn failures_are_ordinary(snap: &network_status::NetworkStatusSnapshot) -> bool {
    snap.open_connections > 0
        && !has_version_mismatch(snap)
        && !snap.gateway_only_persisting
        && !snap.nat_stats.looks_blocked()
}

/// The recent connection failures as list items. A retried gateway fails the
/// same way each time: one line per distinct failure, with a count. Once the
/// record is full, older failures have been dropped from it, so a count is only
/// a lower bound.
fn failure_items(snap: &network_status::NetworkStatusSnapshot) -> String {
    let or_more = if snap.failures.len() >= network_status::MAX_RECORDED_FAILURES {
        "+"
    } else {
        ""
    };
    let mut distinct: Vec<(&network_status::FailureSnapshot, usize)> = Vec::new();
    for f in &snap.failures {
        match distinct
            .iter_mut()
            .find(|(d, _)| d.address == f.address && d.reason_html == f.reason_html)
        {
            Some((_, count)) => *count += 1,
            None => distinct.push((f, 1)),
        }
    }
    distinct
        .into_iter()
        .map(|(f, count)| {
            let times = if count > 1 {
                format!(" ({count}{or_more} times)")
            } else {
                String::new()
            };
            format!(
                "<li><code>{}</code>{times}: {}</li>",
                f.address, f.reason_html
            )
        })
        .collect()
}

/// More than this many dropped updates per thousand is worth showing. Below
/// it the drops are the odd admission that lost a race for a slot, which the
/// limiter's own stress test accepts (`ring::update_rate_limit`).
const CAPACITY_DROPS_PER_THOUSAND: u64 = 2;

/// The counters that mean something is wrong, in words, for the first card.
///
/// "More counters" is closed by default, so a counter that signals a real
/// problem has to say so outside it. These are the only ones that do:
///
/// - the work queue is at least half full now, the depth at which the queue
///   itself logs a warning;
/// - the work queue filled up and refused work;
/// - updates were lost because the rate limiter's table was full, beyond the
///   odd lost race;
/// - a limit let work through unchecked because its own table was full. Both
///   such counters are documented as "should be zero".
///
/// Nothing else may appear here (#5770). Rate-limited updates, replaced table
/// entries, background work put off (it is retried), a past queue peak, failed
/// connection attempts and a missing ring neighbor are normal on a healthy
/// node. One peer or one contract hitting its own limit is not normal for that
/// peer or contract, but it means the limit worked: nothing is wrong with this
/// node, and its owner has nothing to do.
fn build_counter_notes(snap: &network_status::NetworkStatusSnapshot) -> String {
    let ring = &snap.ring_stats;
    let queue = &snap.fair_queue;
    let updates = |n: u64| if n == 1 { "update was" } else { "updates were" };
    let mut notes: Vec<String> = Vec::new();

    // "Work", not "requests": the queue also holds relayed and background work.
    if queue.depth_total >= crate::contract::FAIR_QUEUE_BACKLOG_WARN_DEPTH {
        notes.push(format!(
            "{} pieces of work are waiting in this node's queue right now, which is at least half full. Apps may respond slowly.",
            queue.depth_total
        ));
    }
    let current_notes = notes.len();

    // "Or nearly full": relayed and background work is refused a little before
    // the end, to keep room for local clients.
    if queue.rejected_global_capacity > 0 {
        let n = queue.rejected_global_capacity;
        let work = if n == 1 {
            "piece of work was"
        } else {
            "pieces of work were"
        };
        notes.push(format!(
            "{n} {work} refused because this node's queue was full or nearly full."
        ));
    }
    let dropped = ring.updates_capacity_dropped;
    let considered = ring.updates_accepted.saturating_add(dropped);
    if dropped.saturating_mul(1000) > considered.saturating_mul(CAPACITY_DROPS_PER_THOUSAND) {
        notes.push(format!(
            "{dropped} {} dropped because the table that tracks them was full.",
            if dropped == 1 {
                "update from peers was"
            } else {
                "updates from peers were"
            }
        ));
    }
    // These two lead with the full table. A peer can inflate the count once
    // the table is full, so the count is not the finding.
    if ring.updates_sender_budget_unmetered > 0 {
        let n = ring.updates_sender_budget_unmetered;
        notes.push(format!(
            "The table behind the limit on new contracts filled up, so {n} {} not limited.",
            updates(n)
        ));
    }
    if ring.updates_merge_budget_unmetered > 0 {
        let n = ring.updates_merge_budget_unmetered;
        notes.push(format!(
            "The table behind the limit on fast-changing contracts filled up, so {n} {} not limited.",
            updates(n)
        ));
    }
    if notes.is_empty() {
        return String::new();
    }
    // Everything but the current queue depth is a total, so it stays after the
    // problem is over. Say so, but not beside a note about right now.
    let period = if notes.len() > current_notes {
        format!(
            "Totals cover the {} since this node started, so the problem may be over. ",
            format_duration(snap.elapsed_secs)
        )
    } else {
        String::new()
    };
    let items: String = notes
        .iter()
        .map(|n| format!("<li>{}</li>", html_escape(n)))
        .collect();
    format!(
        r##"<div class="counter-notes" id="counter-notes">
            <h3>Worth checking</h3>
            <ul>{items}</ul>
            <p>{period}<a href="#diag-counters">See all counters</a>.</p>
        </div>"##,
    )
}

/// One row of the "More counters" card. The explanation is always visible
/// text, never a tooltip: a `title` cannot be read by touch or keyboard.
fn counter_row(label: &str, value: &str, explanation: &str) -> String {
    format!(
        r#"<div class="counter"><dt>{label}</dt><dd class="counter-value">{value}</dd><dd class="counter-note">{explanation}</dd></div>"#,
        label = html_escape(label),
        value = html_escape(value),
        explanation = html_escape(explanation),
    )
}

fn counter_group(title: &str, rows: &[String]) -> String {
    format!(
        r#"<h3 class="counter-group">{}</h3><dl class="counters">{}</dl>"#,
        html_escape(title),
        rows.concat(),
    )
}

/// The internal counters, closed by default and grouped by subject (#6927).
///
/// The ids matter: `dashboard.js` reopens a `<details>` after the 5 second
/// refresh only if it has one, and opens `#more-counters` when a link points
/// at this card.
pub fn build_counters_card(snap: &Option<network_status::NetworkStatusSnapshot>) -> String {
    let Some(snap) = snap else {
        return String::new();
    };
    let ring = &snap.ring_stats;
    let queue = &snap.fair_queue;
    let mut body = String::new();

    let nat = &snap.nat_stats;
    let nat_value = if nat.attempts > 0 {
        nat_counts(nat)
    } else {
        "none yet".to_string()
    };
    // The reassurance only when some attempts failed and nothing is wrong: with
    // no failures it would describe something that did not happen, and when the
    // node is disconnected, looks blocked or has only gateways it would
    // contradict the first card.
    let nat_note = if nat.successes < nat.attempts && failures_are_ordinary(snap) {
        "Direct connections opened to other peers, out of the attempts made. Failed attempts are normal: many peers sit behind routers that block unsolicited connections, and your node keeps trying others."
    } else {
        "Direct connections opened to other peers, out of the attempts made."
    };
    body.push_str(&counter_group(
        "Connections",
        &[
            counter_row(
                "Peers in the ring",
                &ring.connection_count.to_string(),
                "Connected peers that have a place in this node's routing ring. A new connection may not have one yet, so this can differ from the count in the first card.",
            ),
            // `connection_attempts` is only incremented when an attempt FAILS
            // (`record_gateway_failure`), so the label says so (#5538).
            counter_row(
                "Failed connection attempts",
                &snap.connection_attempts.to_string(),
                if failures_are_ordinary(snap) {
                    "Attempts to reach another node that did not connect. Some always fail, because nodes come and go."
                } else {
                    "Attempts to reach another node that did not connect."
                },
            ),
            counter_row("NAT hole punching", &nat_value, nat_note),
        ],
    ));
    if failures_are_ordinary(snap) && !snap.failures.is_empty() {
        // Infallible: writing to a String cannot fail.
        write!(
            body,
            r#"<details class="diagnostics-muted" id="connection-failures">
                <summary>{n} recent connection attempt(s) failed <span class="muted-hint">(normal)</span></summary>
                <ul>{items}</ul>
            </details>"#,
            n = snap.failures.len(),
            items = failure_items(snap),
        )
        .unwrap();
    }

    if ring.leaves_served > 0 {
        body.push_str(&counter_group(
            "IPv6-only nodes",
            &[counter_row(
                "Served now",
                &ring.leaves_served.to_string(),
                "Nodes without IPv4 that reach the network through this gateway. They come on top of its other connections.",
            )],
        ));
    }

    // A peer with BOTH a nearest higher and a nearest lower neighbor has the
    // base lattice greedy routing needs. Shown once it has any connections. A
    // leaf has no place in the ring, so it has no neighbors to show.
    if ring.is_leaf {
        body.push_str(&counter_group(
            "Place in the network",
            &[counter_row(
                "Connected through",
                "gateways only",
                "IPv4 does not work here, so this node uses the network through gateways that have IPv6. It checks regularly whether IPv4 works again.",
            )],
        ));
    } else if snap.open_connections > 0 {
        let held = |held: bool, dist: Option<f64>| match (held, dist) {
            (true, Some(d)) => format!("yes ({d:.4})"),
            (true, None) => "yes".to_string(),
            (false, _) => "no".to_string(),
        };
        body.push_str(&counter_group(
            "Place in the network",
            &[
                counter_row(
                    "Neighbor above",
                    &held(ring.lattice_has_successor, ring.lattice_successor_distance),
                    "Whether this node has a peer just above it on the ring, and how far away it is (0.5 is the far side). \u{201c}No\u{201d} is normal while joining.",
                ),
                counter_row(
                    "Neighbor below",
                    &held(
                        ring.lattice_has_predecessor,
                        ring.lattice_predecessor_distance,
                    ),
                    "The same, for the peer just below it on the ring.",
                ),
                counter_row(
                    "Closer neighbors found",
                    &format!(
                        "{}/{}",
                        ring.lattice_probe_improvements, ring.lattice_probes_issued
                    ),
                    "Times this node gained a closer neighbor, then searches made. The two are counted separately, and the first slows down once the neighbors are close.",
                ),
            ],
        ));
    }

    // Shown once the limiter has seen traffic, so an idle node stays short.
    if ring.updates_accepted > 0
        || ring.updates_rate_limited > 0
        || ring.updates_capacity_dropped > 0
        || ring.updates_capacity_evicted > 0
        || ring.updates_sender_budget_dropped > 0
        || ring.updates_sender_budget_unmetered > 0
        || ring.updates_merge_budget_dropped > 0
        || ring.updates_merge_budget_unmetered > 0
    {
        let rows: Vec<String> = [
            (
                "Updates accepted",
                ring.updates_accepted,
                "Contract updates from peers that passed this node's rate limit.",
            ),
            (
                "Over the rate limit",
                ring.updates_rate_limited,
                "Updates dropped because one peer sent them too fast for one contract. Some are normal on a busy node.",
            ),
            (
                "Dropped, table full",
                ring.updates_capacity_dropped,
                "Updates dropped because the table that tracks peers and contracts was full and could not make room.",
            ),
            (
                "Table entries replaced",
                ring.updates_capacity_evicted,
                "Oldest entries removed from that table to make room. Normal on a busy node, and no update is lost.",
            ),
            (
                "Too many new contracts",
                ring.updates_sender_budget_dropped,
                "Updates dropped because one peer sent updates for contracts this node was not tracking faster than it allows.",
            ),
            (
                "New contracts not limited",
                ring.updates_sender_budget_unmetered,
                "Updates let through without that limit because its table was full. Should be 0.",
            ),
            (
                "Contract changing too fast",
                ring.updates_merge_budget_dropped,
                "Updates dropped because one contract was changing faster than this node allows.",
            ),
            (
                "Fast changes not limited",
                ring.updates_merge_budget_unmetered,
                "Updates let through without that limit because its table was full. Should be 0.",
            ),
        ]
        .into_iter()
        .map(|(label, value, note)| counter_row(label, &value.to_string(), note))
        .collect();
        body.push_str(&counter_group("Updates from peers", &rows));
    }

    // Contract-handler queue occupancy (#4917). Every client operation passes
    // through this queue on its way to the single-threaded WASM executor, so a
    // sustained backlog here is what a user experiences as a slow or
    // timed-out request (#4912).
    //
    // Hidden while the queue has never been used AND has never rejected
    // anything. The peak is the load-bearing number: this page is polled, and
    // a burst between two polls leaves no trace in the current depth. The two
    // causes of a refusal stay separate because they call for different
    // responses: the whole node is behind, or one contract is.
    if queue.high_water > 0 || queue.rejected_global_capacity > 0 || queue.rejected_per_contract > 0
    {
        body.push_str(&counter_group(
            "Work queue",
            &[
                counter_row(
                    "Waiting now",
                    &queue.depth_total.to_string(),
                    "Work waiting for the part of the node that runs contracts.",
                ),
                counter_row(
                    "Most waiting at once",
                    &queue.high_water.to_string(),
                    "The most work that has waited at one time since the node started.",
                ),
                counter_row(
                    "Refused, queue full",
                    &queue.rejected_global_capacity.to_string(),
                    "Work refused because the queue was full or nearly full. Should be 0.",
                ),
                counter_row(
                    "Refused, one contract too busy",
                    &queue.rejected_per_contract.to_string(),
                    "Work refused because one contract or delegate already had too much waiting. The others are not affected.",
                ),
                counter_row(
                    "Background work put off",
                    &queue.background_shed.to_string(),
                    "Low-priority work set aside to make room for requests. The node tries it again later.",
                ),
            ],
        ));
    }

    format!(
        r#"<div class="card">
            <details class="counters-details" id="more-counters">
                <summary><h2>More counters</h2></summary>
                <p class="note">For developers and anyone tracing a problem. Most of these are totals since the node started. The ones that point to a problem with this node are repeated in the first card.</p>
                {body}
            </details>
        </div>"#,
    )
}

/// Format bytes as a human-readable string (e.g., "1.2 MB").
pub fn format_bytes(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = 1024 * KB;
    const GB: u64 = 1024 * MB;

    if bytes >= GB {
        format!("{:.1} GB", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{:.1} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.1} KB", bytes as f64 / KB as f64)
    } else {
        format!("{bytes} B")
    }
}

/// Presets offered in the local dashboard's upload limit control (#6375).
const BANDWIDTH_PRESETS: &[(&str, &str, Option<u64>)] = &[
    ("Unlimited", "No cap", None),
    (
        "Home",
        "1 MB/s",
        Some(crate::config::DEFAULT_PEER_TOTAL_BANDWIDTH_LIMIT as u64),
    ),
    ("Shared / Slow", "500 KB/s", Some(500_000)),
    ("Mobile / Metered", "250 KB/s", Some(250_000)),
];

/// `age` in seconds, rounded up to what `format_duration` can show, so the
/// period printed is never shorter than the real one. It drops the seconds from
/// one hour up.
fn whole_period_secs(age: std::time::Duration) -> u64 {
    let secs = age.as_secs() + 1;
    if secs < 3600 {
        secs
    } else {
        secs.div_ceil(60) * 60
    }
}

#[cfg(test)]
pub fn build_transfer_card(snap: &Option<network_status::NetworkStatusSnapshot>) -> String {
    build_transfer_card_for(snap, false)
}

pub(super) fn build_transfer_card_for(
    snap: &Option<network_status::NetworkStatusSnapshot>,
    hosted: bool,
) -> String {
    let Some(snap) = snap else {
        return String::new();
    };
    // Always show the card once the node has been up for more than a few
    // seconds: initial connection flapping shouldn't make the panel
    // appear/disappear rhythmically during auto-refresh.
    if snap.bytes_uploaded == 0 && snap.bytes_downloaded == 0 && snap.elapsed_secs < 10 {
        return String::new();
    }

    let ts = &snap.transport_snapshot;

    // Its own row, not a note on "Uploaded": it can cover a different period,
    // and it is the average speed of the fastest single stream rather than the
    // peak of the upload total. Only outbound streams are recorded, here and in
    // the row of completed and failed ones, so both say "upload".
    let fastest_str = if ts.peak_throughput_bps > 0 {
        format!(
            r#"<div class="transfer-stat">
                <span class="transfer-label">Fastest upload</span>
                <span class="transfer-value">{}/s</span>
            </div>"#,
            format_bytes(ts.peak_throughput_bps)
        )
    } else {
        String::new()
    };

    let rtt_str = if ts.avg_rtt_us > 0 {
        format!(
            r#"<div class="transfer-stat">
                <span class="transfer-label">RTT (avg/min/max)</span>
                <span class="transfer-value">{avg}ms / {min}ms / {max}ms</span>
            </div>"#,
            avg = format_args!("{:.1}", ts.avg_rtt_us as f64 / 1000.0),
            min = format_args!("{:.1}", ts.min_rtt_us as f64 / 1000.0),
            max = format_args!("{:.1}", ts.max_rtt_us as f64 / 1000.0),
        )
    } else {
        String::new()
    };

    // Sampled at the end of each upload. `avg_cwnd_bytes` is `None` when no
    // bounded window was sampled, so the row is hidden.
    //
    // Two figures in the snapshot are left out because no period describes
    // them. `peak_cwnd_bytes` can be a connection's all-time peak, however long
    // ago. `slowdowns_triggered` adds a LEDBAT connection's running total again
    // for every upload it finishes, so it is not a count of slowdowns.
    let cwnd_str = if let Some(avg_cwnd) = ts.avg_cwnd_bytes.filter(|v| *v > 0) {
        format!(
            r#"<div class="transfer-stat">
                <span class="transfer-label">cwnd (avg/min)</span>
                <span class="transfer-value">{avg} / {min}</span>
            </div>"#,
            avg = format_bytes(avg_cwnd as u64),
            min = format_bytes(ts.min_cwnd_bytes as u64),
        )
    } else {
        String::new()
    };

    // Only render the average when something actually completed.
    // `avg_transfer_time_ms` is a sentinel 0 when `transfers_completed == 0`
    // (metrics.rs guards the division), so an all-failures window would
    // otherwise render "0 ok / 3 fail (0.000s avg)", presenting the sentinel
    // as a measured timing. That window became reachable when #4827 gave
    // `transfers_failed` a writer: before that the counter was structurally 0,
    // so this row only ever rendered with >=1 completion and the avg was always
    // real.
    let avg_str = if ts.transfers_completed > 0 {
        format!(
            r#" <span class="transfer-detail">({avg}s avg)</span>"#,
            avg = format_args!("{:.3}", ts.avg_transfer_time_ms as f64 / 1000.0),
        )
    } else {
        String::new()
    };

    let xfer_str = if ts.transfers_completed > 0 || ts.transfers_failed > 0 {
        format!(
            r#"<div class="transfer-stat">
                <span class="transfer-label">Uploads (avg time)</span>
                <span class="transfer-value">{ok} ok / {fail} fail{avg_str}</span>
            </div>"#,
            ok = ts.transfers_completed,
            fail = ts.transfers_failed,
        )
    } else {
        String::new()
    };

    let totals_rows = {
        let t = &snap.transfer_totals;
        if t.today_uploaded > 0
            || t.today_downloaded > 0
            || t.month_uploaded > 0
            || t.month_downloaded > 0
            || snap.bandwidth_control.configurable
        {
            format!(
                r#"<div class="transfer-stat">
                <span class="transfer-label">Today</span>
                <span class="transfer-value">{today_up} up / {today_down} down</span>
            </div>
            <div class="transfer-stat">
                <span class="transfer-label">This month</span>
                <span class="transfer-value">{month_up} up / {month_down} down</span>
            </div>"#,
                today_up = format_bytes(t.today_uploaded),
                today_down = format_bytes(t.today_downloaded),
                month_up = format_bytes(t.month_uploaded),
                month_down = format_bytes(t.month_downloaded),
            )
        } else {
            String::new()
        }
    };

    let cap_control = if !hosted && snap.bandwidth_control.configurable {
        bandwidth_control_section(&snap.bandwidth_control)
    } else {
        String::new()
    };

    // The byte totals count from node start. The rows below them are reset on
    // the telemetry worker's snapshot timer, so on a node that reports
    // telemetry they cover a different period and need their own heading
    // (#4860). With telemetry off nothing resets them and one heading covers
    // every row.
    let period_rows = format!("{xfer_str}{fastest_str}{rtt_str}{cwnd_str}");
    let period_heading = match snap.transport_period_age {
        Some(age) if !period_rows.is_empty() => format!(
            r#"<h3 class="transfer-period">Recorded in the last {}</h3>"#,
            format_duration(whole_period_secs(age))
        ),
        Some(_) | None => String::new(),
    };

    format!(
        r#"<div class="card">
            <h2>Data Transfer</h2>
            {bandwidth}
            {cap_control}
            {totals_rows}
            <h3 class="transfer-period">Since this node started</h3>
            <div class="transfer-stat">
                <span class="transfer-label">Uploaded</span>
                <span class="transfer-value">{uploaded}</span>
            </div>
            <div class="transfer-stat">
                <span class="transfer-label">Downloaded</span>
                <span class="transfer-value">{downloaded}</span>
            </div>
            {period_heading}
            {period_rows}
        </div>"#,
        bandwidth = bandwidth_section(
            &snap.bandwidth_history,
            snap.bandwidth_control
                .upload_cap_bytes_per_sec
                .filter(|&c| c > 0),
        ),
        cap_control = cap_control,
        totals_rows = totals_rows,
        uploaded = format_bytes(snap.bytes_uploaded),
        downloaded = format_bytes(snap.bytes_downloaded),
    )
}

/// One-time telemetry opt-in prompt for existing users upgrading to the
/// opt-in default (#6516). Shown only on local (non-hosted) nodes until
/// the user answers or dismisses it, or if telemetry is already enabled.
///
/// Held back while the banner says the node is connecting or cannot connect,
/// so the request never competes with a problem the user has to fix first.
pub(super) fn build_telemetry_prompt_for(
    snap: &Option<network_status::NetworkStatusSnapshot>,
    hosted: bool,
) -> String {
    if hosted {
        return String::new();
    }
    let Some(snap) = snap else {
        return String::new();
    };
    match snap.health {
        network_status::HealthLevel::Healthy | network_status::HealthLevel::Degraded => {}
        network_status::HealthLevel::Connecting | network_status::HealthLevel::Trouble => {
            return String::new();
        }
    }
    let t = snap.telemetry_control;
    if !t.configurable || t.prompted || t.running_enabled || t.saved_enabled {
        return String::new();
    }
    r#"<div class="card telemetry-prompt" id="telemetry-prompt" role="region" aria-label="Telemetry opt-in">
        <div class="telemetry-prompt-header">
            <h2>Help improve Freenet with node telemetry?</h2>
            <button type="button" class="telemetry-dismiss-btn" data-telemetry-choice="false" aria-label="Dismiss telemetry prompt" title="Keep telemetry off">&times;</button>
        </div>
        <p class="note">
            Telemetry is now off by default. If you turn it on, this node sends its public IP address and port, public key, peer connections, contract keys, OS/architecture, version, and operation timings over HTTPS to the public dashboard at <a href="https://telemetry.freenet.org" target="_blank" rel="noopener noreferrer">telemetry.freenet.org</a>. Contract content is never sent.
        </p>
        <div class="telemetry-actions">
            <button type="button" class="import-btn import-btn-primary telemetry-choice-btn" data-telemetry-choice="true">Share telemetry</button>
            <button type="button" class="import-btn import-btn-secondary telemetry-choice-btn" data-telemetry-choice="false">Keep off</button>
            <span class="telemetry-status" id="telemetry-prompt-status" role="status" aria-live="polite"></span>
        </div>
    </div>"#.to_string()
}

/// Permanent telemetry toggle card in the Diagnostics tab (#6516).
/// Rendered only on local (non-hosted) nodes with a wired controller.
pub(super) fn build_telemetry_card_for(
    snap: &Option<network_status::NetworkStatusSnapshot>,
    hosted: bool,
) -> String {
    if hosted {
        return String::new();
    }
    let Some(snap) = snap else {
        return String::new();
    };
    let t = snap.telemetry_control;
    if !t.configurable {
        return String::new();
    }
    let off_active = if !t.saved_enabled {
        " bw-preset-active"
    } else {
        ""
    };
    let on_active = if t.saved_enabled {
        " bw-preset-active"
    } else {
        ""
    };
    let off_pressed = if !t.saved_enabled { "true" } else { "false" };
    let on_pressed = if t.saved_enabled { "true" } else { "false" };
    let override_note = if t.overridden_by_cli_or_env {
        r#"<p class="note">Note: telemetry is currently set by a CLI flag or <code>FREENET_TELEMETRY_ENABLED</code>, which overrides <code>config.toml</code> on startup.</p>"#
    } else {
        ""
    };
    let state_note = if t.restart_required {
        if t.saved_enabled {
            r#"<p class="telemetry-restart-note">Saved as On in <code>config.toml</code>. Restart Freenet to start sending telemetry.</p>"#
        } else {
            r#"<p class="telemetry-restart-note">Saved as Off in <code>config.toml</code>. Restart Freenet to stop sending telemetry.</p>"#
        }
    } else if t.running_enabled {
        r#"<p class="note">Currently On. Sending node telemetry to <a href="https://telemetry.freenet.org" target="_blank" rel="noopener noreferrer">telemetry.freenet.org</a>.</p>"#
    } else {
        r#"<p class="note">Currently Off. No telemetry is being sent.</p>"#
    };
    format!(
        r#"<div class="card" id="telemetry-card">
            <h2>Telemetry</h2>
            <p class="note">
                Share node telemetry with the public dashboard at <a href="https://telemetry.freenet.org" target="_blank" rel="noopener noreferrer">telemetry.freenet.org</a> to help improve Freenet. Includes this node's public IP address and port, public key, peer connections, contract keys, OS/architecture, version, and operation timings over HTTPS. Contract content is never sent.
            </p>
            <div class="bw-control">
                <div class="bw-control-header">
                    <span class="bw-control-title">Node telemetry</span>
                    <span class="bw-cap-status" id="telemetry-card-status" role="status" aria-live="polite"></span>
                </div>
                <div class="bw-presets" role="group" aria-label="Telemetry setting">
                    <button type="button" class="bw-preset telemetry-choice-btn{off_active}" data-telemetry-choice="false" aria-pressed="{off_pressed}"><span class="bw-preset-name">Off</span><span class="bw-preset-sub">Default</span></button>
                    <button type="button" class="bw-preset telemetry-choice-btn{on_active}" data-telemetry-choice="true" aria-pressed="{on_pressed}"><span class="bw-preset-name">On</span><span class="bw-preset-sub">Share via HTTPS</span></button>
                </div>
            </div>
            {state_note}
            {override_note}
        </div>"#,
    )
}

/// Simple preset selector for the live upload bandwidth cap (#6375).
/// Rendered only on local (non-hosted) nodes with a wired controller.
fn bandwidth_control_section(bw: &network_status::BandwidthControlSnapshot) -> String {
    use std::fmt::Write;

    let current = bw.upload_cap_bytes_per_sec.filter(|&c| c > 0);
    let is_custom =
        current.is_some() && !BANDWIDTH_PRESETS.iter().any(|&(_, _, val)| val == current);

    let mut buttons = String::new();
    for &(label, subtitle, value) in BANDWIDTH_PRESETS {
        let active = current == value;
        let active_cls = if active { " bw-preset-active" } else { "" };
        let pressed = if active { "true" } else { "false" };
        let data_val = value.unwrap_or(0);
        write!(
            buttons,
            r#"<button type="button" class="bw-preset{active_cls}" data-bw-cap="{data_val}" aria-pressed="{pressed}"><span class="bw-preset-name">{label}</span><span class="bw-preset-sub">{subtitle}</span></button>"#
        )
        .ok();
    }

    let custom_active_cls = if is_custom { " bw-preset-active" } else { "" };
    let custom_pressed = if is_custom { "true" } else { "false" };
    let custom_sub = if is_custom {
        super::charts::fmt_speed(current.unwrap_or(0) as f64)
    } else {
        "Set speed".to_string()
    };
    let current_attr = current.unwrap_or(0);
    write!(
        buttons,
        r#"<button type="button" class="bw-preset bw-custom-open-btn{custom_active_cls}" data-bw-current="{current_attr}" aria-pressed="{custom_pressed}" aria-haspopup="dialog"><span class="bw-preset-name">Custom&hellip;</span><span class="bw-preset-sub">{custom_sub}</span></button>"#
    )
    .ok();

    let low_cap_warn = match current {
        Some(cap)
            if bw.recommended_min_bytes_per_sec > 0
                && cap < bw.recommended_min_bytes_per_sec as u64 =>
        {
            format!(
                r#"<p class="bw-cap-warn">Below recommended {} for this node's connection limit; transfers may be slow.</p>"#,
                super::charts::fmt_speed(bw.recommended_min_bytes_per_sec as f64),
            )
        }
        _ => String::new(),
    };

    format!(
        r#"<div class="bw-control">
                <div class="bw-control-header">
                    <span class="bw-control-title">Upload limit</span>
                    <span class="bw-cap-status" id="bw-cap-status" role="status" aria-live="polite"></span>
                </div>
                <div class="bw-presets" role="group" aria-label="Upload bandwidth limit presets">{buttons}</div>
                {low_cap_warn}
            </div>"#
    )
}

/// The sampler runs every second, so a newest sample older than this means it
/// has stalled.
const BANDWIDTH_STALE_AFTER_SECS: u64 = 3;

/// The last minute of upload and download rates (#5152), drawn from the
/// node's 1 Hz bandwidth sampler. Ported from the browser-side chart in #5218
/// by @Je3r.
fn bandwidth_section(history: &[RateSample], upload_cap: Option<u64>) -> String {
    let cap_legend = match upload_cap {
        Some(cap) => format!(
            r#"<span class="bw-key"><span class="bw-swatch bw-swatch-cap"></span>Cap <b>{}</b></span>"#,
            super::charts::fmt_speed(cap as f64),
        ),
        None => String::new(),
    };
    let body = match history.last() {
        // One sample is a dot, not a line; wait for the second.
        Some(latest) if history.len() >= 2 => {
            // Say how old the headline figures are rather than present a
            // stalled sampler's last reading as current.
            let age = latest.age.as_secs();
            let stale = if age > BANDWIDTH_STALE_AFTER_SECS {
                format!(r#"<span class="bw-stale">as of {age} s ago</span>"#)
            } else {
                String::new()
            };
            format!(
                r#"<p class="bw-now"><span>Latest:</span><span class="bw-key"><span class="bw-swatch bw-swatch-up"></span>Upload <b>{up}</b></span><span class="bw-key"><span class="bw-swatch bw-swatch-down"></span>Download <b>{down}</b></span>{cap_legend}{stale}</p>{chart}"#,
                // Decimal units, like every speed chart on the dashboard; the
                // card's lifetime totals above use binary units (format_bytes).
                up = super::charts::fmt_speed(latest.up_bytes_per_sec),
                down = super::charts::fmt_speed(latest.down_bytes_per_sec),
                chart = super::charts::responsive(|width| {
                    bandwidth_chart(width, history, upload_cap)
                }),
            )
        }
        _ => r#"<p class="empty">Measuring transfer rates&hellip;</p>"#.to_string(),
    };
    format!(
        r#"<div class="bw-section">
                <h3>Transfer rate, last minute</h3>
                {body}
                <p class="bw-note">Freenet traffic only, as encrypted UDP datagrams without UDP or IP headers. Upload counts every datagram sent; download leaves out the opening packet of each inbound connection and anything that fails to decrypt.</p>
            </div>"#
    )
}

/// Upper end and step of a linear rate axis: 1, 2 or 5 times a power of ten,
/// about three steps to the top. An idle node gets a 0 to 1 KB/s axis rather
/// than a zero-height one.
pub(super) fn rate_axis(max: f64) -> (f64, f64) {
    let max = if max.is_finite() { max.max(1e3) } else { 1e3 };
    let rough = max / 3.0;
    let magnitude = 10f64.powf(rough.log10().floor());
    let step = [1.0, 2.0, 5.0, 10.0]
        .into_iter()
        .map(|m| m * magnitude)
        .find(|&step| step >= rough)
        .unwrap_or(10.0 * magnitude);
    ((max / step).ceil() * step, step)
}

/// The rate chart at one width. Upload is the solid line, download dashed;
/// the x axis runs from one minute ago to now. At phone width the points
/// carry no tooltips, which a touch screen cannot show anyway.
fn bandwidth_chart(width: f64, history: &[RateSample], upload_cap: Option<u64>) -> String {
    use super::charts::{fmt_speed, tooltip};
    use std::fmt::Write;

    let narrow = width < 450.0;
    let (h, left, right, top, bottom) = (150.0, 62.0, 10.0, 8.0, 22.0);
    let plot_w = width - left - right;
    let plot_h = h - top - bottom;
    let window = crate::transport::bandwidth_history::WINDOW.as_secs_f64();
    let peak = history
        .iter()
        .map(|s| s.up_bytes_per_sec.max(s.down_bytes_per_sec))
        .fold(0.0, f64::max);
    // Only stretch the y-axis to include the cap line when doing so will not
    // flatten quiet traffic; otherwise the cap is still shown in the legend.
    // Above 2x current peak traffic the curve would squash into the bottom
    // strip; on an idle chart (peak == 0), cap lines up to 2 MB/s remain readable.
    const CAP_LINE_PEAK_MULTIPLIER: f64 = 2.0;
    const CAP_LINE_IDLE_MAX_BYTES_PER_SEC: f64 = 2_000_000.0;
    let draw_cap_line = upload_cap.map(|cap| cap as f64).filter(|&cap_f| {
        cap_f <= peak * CAP_LINE_PEAK_MULTIPLIER
            || (peak == 0.0 && cap_f <= CAP_LINE_IDLE_MAX_BYTES_PER_SEC)
    });
    let axis_max = match draw_cap_line {
        Some(cap_f) => peak.max(cap_f),
        None => peak,
    };
    let (y_max, step) = rate_axis(axis_max);
    let x = |s: &RateSample| left + (1.0 - s.age.as_secs_f64() / window).clamp(0.0, 1.0) * plot_w;
    let y = |v: f64| top + (1.0 - (v / y_max).clamp(0.0, 1.0)) * plot_h;

    let mut svg = format!(
        r#"<svg viewBox="0 0 {width} {h}" class="mchart" role="img" aria-label="Upload and download rate over the last minute">"#
    );
    let mut tick = 0.0;
    while tick <= y_max + step / 2.0 {
        write!(
            svg,
            r#"<line x1="{left}" x2="{:.1}" y1="{yy:.1}" y2="{yy:.1}" class="grid"/><text x="{:.1}" y="{:.1}" text-anchor="end">{}</text>"#,
            width - right,
            left - 6.0,
            y(tick) + 3.0,
            fmt_speed(tick),
            yy = y(tick),
        )
        .ok();
        tick += step;
    }
    write!(
        svg,
        r#"<line x1="{left}" x2="{:.1}" y1="{yy:.1}" y2="{yy:.1}" class="ax"/>"#,
        width - right,
        yy = h - bottom
    )
    .ok();
    let labels: &[(f64, &str)] = if narrow {
        &[(60.0, "1 min ago"), (30.0, "30 s"), (0.0, "now")]
    } else {
        &[
            (60.0, "1 min ago"),
            (45.0, "45 s"),
            (30.0, "30 s"),
            (15.0, "15 s"),
            (0.0, "now"),
        ]
    };
    for &(ago, label) in labels {
        let anchor = if ago >= window {
            "start"
        } else if ago == 0.0 {
            "end"
        } else {
            "middle"
        };
        write!(
            svg,
            r#"<text x="{:.1}" y="{:.1}" text-anchor="{anchor}">{label}</text>"#,
            left + (1.0 - ago / window) * plot_w,
            h - bottom + 14.0
        )
        .ok();
    }
    let path = |rate: fn(&RateSample) -> f64| -> String {
        let mut d = String::new();
        for (i, s) in history.iter().enumerate() {
            write!(
                d,
                "{}{:.1},{:.1}",
                if i == 0 { "M" } else { " L" },
                x(s),
                y(rate(s))
            )
            .ok();
        }
        d
    };
    if !narrow {
        // An invisible column per sample, one sampling interval wide and
        // kept inside the plot, so hovering anywhere above a point shows
        // both rates at that moment.
        let col =
            plot_w * crate::transport::bandwidth_history::SAMPLE_INTERVAL.as_secs_f64() / window;
        for s in history {
            // Trimmed rather than shifted at the plot edges, so an edge
            // column never covers its neighbour's point.
            let x0 = (x(s) - col / 2.0).max(left);
            let x1 = (x(s) + col / 2.0).min(width - right);
            let ago = s.age.as_secs_f64().round();
            let when = if ago < 1.0 {
                "now".to_string()
            } else {
                format!("{ago:.0} s ago")
            };
            write!(
                svg,
                r#"<rect x="{x0:.1}" y="{top}" width="{:.1}" height="{plot_h}" class="bw-hit">{}</rect>"#,
                (x1 - x0).max(0.0),
                tooltip(
                    &format!(
                        "{when}: upload {}, download {}",
                        fmt_speed(s.up_bytes_per_sec),
                        fmt_speed(s.down_bytes_per_sec)
                    ),
                    narrow
                ),
            )
            .ok();
        }
    }
    // Lines after the hover columns, so a highlighted column sits behind
    // them; the lines ignore the pointer so the column still gets the hover.
    if let Some(cap_f) = draw_cap_line {
        let cy = y(cap_f);
        write!(
            svg,
            r#"<line x1="{left}" x2="{:.1}" y1="{cy:.1}" y2="{cy:.1}" class="bw-line-cap"/>"#,
            width - right,
        )
        .ok();
    }
    write!(
        svg,
        r#"<path d="{}" class="bw-line-down"/><path d="{}" class="bw-line-up"/>"#,
        path(|s| s.down_bytes_per_sec),
        path(|s| s.up_bytes_per_sec),
    )
    .ok();
    svg.push_str("</svg>");
    svg
}

pub fn build_peers_card(snap: &Option<network_status::NetworkStatusSnapshot>) -> String {
    let Some(snap) = snap else {
        return String::new();
    };
    if snap.peers.is_empty() && snap.open_connections == 0 {
        return String::new();
    }

    let own_loc = snap
        .own_location
        .map(|l| format!(r#"<span class="own-loc">Your location: {:.4}</span>"#, l))
        .unwrap_or_default();

    if snap.peers.is_empty() {
        return format!(
            r#"<div class="card">
                <div class="card-header"><h2>Network Peers</h2>{own_loc}</div>
                <p class="empty">No peers connected</p>
            </div>"#,
            own_loc = own_loc,
        );
    }

    let ring_svg = build_ring_svg(snap.own_location, &snap.peers, &snap.contracts);

    let mut rows = String::new();
    for p in &snap.peers {
        let peer_type = if p.is_gateway { "Gateway" } else { "Peer" };
        let loc_sort = p.location.map(|l| l.to_string()).unwrap_or_default();
        let loc = p
            .location
            .map(|l| format!("{:.4}", l))
            .unwrap_or_else(|| "-".to_string());
        let sent = if p.bytes_sent > 0 {
            format_bytes(p.bytes_sent)
        } else {
            "-".to_string()
        };
        let recv = if p.bytes_received > 0 {
            format_bytes(p.bytes_received)
        } else {
            "-".to_string()
        };
        rows.push_str(&format!(
            r#"<tr class="peer-row" onclick="window.location='/peer/{addr_enc}'"><td data-sort="{addr_enc}"><code>{addr}</code></td><td data-sort="{loc_sort}">{loc}</td><td data-sort="{ptype}">{ptype}</td><td data-sort="{bytes_sent}">{sent}</td><td data-sort="{bytes_recv}">{recv}</td><td data-sort="{conn_secs}">{connected}</td></tr>"#,
            addr_enc = html_escape(&p.address.to_string()),
            addr = p.address,
            loc_sort = loc_sort,
            loc = loc,
            ptype = peer_type,
            bytes_sent = p.bytes_sent,
            sent = sent,
            bytes_recv = p.bytes_received,
            recv = recv,
            conn_secs = p.connected_secs,
            connected = format_duration(p.connected_secs),
        ));
    }

    format!(
        r#"<div class="card">
            <div class="card-header"><h2>Network Peers</h2>{own_loc}</div>
            {ring_svg}
            {filter_controls}
            <div class="table-wrap">
                <table class="sortable" data-table-id="peers">
                    <thead><tr><th data-sort-type="text"><button type="button" class="sort-btn">Address</button></th><th data-sort-type="num"><button type="button" class="sort-btn">Location</button></th><th data-sort-type="text"><button type="button" class="sort-btn">Type</button></th><th data-sort-type="num"><button type="button" class="sort-btn">Sent</button></th><th data-sort-type="num"><button type="button" class="sort-btn">Recv</button></th><th data-sort-type="num"><button type="button" class="sort-btn">Connected</button></th></tr></thead>
                    <tbody>{rows}</tbody>
                </table>
            </div>
        </div>"#,
        own_loc = own_loc,
        ring_svg = ring_svg,
        filter_controls = table_filter_controls("peers", "peers"),
        rows = rows,
    )
}

/// Filter + collapse controls for a long table.
///
/// The peers and subscribed-contracts tables are unbounded: a production
/// gateway rendered 210 peer rows, 70% of an 11,780px page, with no way to
/// locate one row. The rows are still all rendered (truncating server-side
/// would make the filter lie about what it searched); `dashboard.js`
/// collapses the table to a readable default and expands it while a query is
/// active.
///
/// Rendered unconditionally rather than only past a threshold, so the control
/// does not appear and disappear as a node's peer count crosses a boundary.
/// The JS hides the toggle itself when there is nothing to collapse.
fn table_filter_controls(table_id: &str, label: &str) -> String {
    format!(
        r#"<div class="table-filter" data-filter-for="{id}">
            <input type="search" class="tf-input" placeholder="Filter {label}…" aria-label="Filter {label}" autocomplete="off" spellcheck="false">
            <span class="tf-status" role="status" aria-live="polite"></span>
            <button type="button" class="tf-toggle" hidden aria-expanded="false"></button>
        </div>"#,
        id = html_escape(table_id),
        label = html_escape(label),
    )
}

/// Build an SVG ring visualization. Two concentric rings:
///
/// - **Outer ring**: peers we're connected to, placed by their
///   ring-location (Kleinberg topology position).
/// - **Inner ring**: contracts the governance manager is tracking,
///   placed by a deterministic hash of the instance id. Colored by
///   governance state.
///
/// Lines (Bezier curves through the interior) go YOU → peer (outer)
/// and YOU → contract (inner). All curves originate from or terminate
/// at YOU: a node only sees its own traffic, so anything else would
/// be fabricated.
///
/// Falls back to outer-ring-only rendering when no governance
/// snapshot is supplied (e.g. tests that pre-date the upgrade).
pub fn build_ring_svg(
    own_location: Option<f64>,
    peers: &[network_status::PeerSnapshot],
    hosted_contracts: &[network_status::ContractSnapshot],
) -> String {
    let has_any_location = own_location.is_some() || peers.iter().any(|p| p.location.is_some());
    if !has_any_location {
        return String::new();
    }

    let size: f64 = 480.0;
    let cx: f64 = size / 2.0;
    let cy: f64 = size / 2.0;
    let r_outer: f64 = 195.0;
    let r_inner: f64 = 120.0;

    let mut svg = format!(
        "<div class=\"ring-wrap\"><svg viewBox=\"0 0 {size:.0} {size:.0}\" class=\"ring-svg\" preserveAspectRatio=\"xMidYMid meet\">"
    );

    let has_inner_ring = !hosted_contracts.is_empty();

    // === Background rings ===
    write!(
        svg,
        "<circle cx=\"{cx}\" cy=\"{cy}\" r=\"{r_outer}\" class=\"ring-track\"/>"
    )
    .ok();
    if has_inner_ring {
        write!(
            svg,
            "<circle cx=\"{cx}\" cy=\"{cy}\" r=\"{r_inner}\" class=\"ring-track\"/>"
        )
        .ok();
    }

    // Helper: location (0.0..1.0) → (x, y) on a ring of given radius.
    // 0.0 is at the top, increasing clockwise.
    let loc_to_xy = |loc: f64, r: f64| -> (f64, f64) {
        let angle = loc * std::f64::consts::TAU - std::f64::consts::FRAC_PI_2;
        (cx + r * angle.cos(), cy + r * angle.sin())
    };

    // Curved chord path generator. Quadratic Bezier from (x1,y1) to
    // (x2,y2) with the control point pulled toward the SVG centre.
    // `bend_base` is the maximum bend for antipodal points; chord
    // length scales bend so short hops look flat and long hops arc
    // through the interior. Matches the telemetry.freenet.org ring
    // routing visualization.
    let curve_path = |x1: f64, y1: f64, x2: f64, y2: f64, bend_base: f64| -> String {
        let dx = x2 - x1;
        let dy = y2 - y1;
        let chord = (dx * dx + dy * dy).sqrt();
        let ratio = (chord / (2.0 * r_outer)).min(1.0);
        let bend = bend_base * ratio;
        let mx = (x1 + x2) / 2.0;
        let my = (y1 + y2) / 2.0;
        let pcx = cx + (mx - cx) * (1.0 - bend);
        let pcy = cy + (my - cy) * (1.0 - bend);
        format!("M {x1:.1},{y1:.1} Q {pcx:.1},{pcy:.1} {x2:.1},{y2:.1}")
    };

    // === Ring labels at top ===
    write!(
        svg,
        "<text x=\"{cx}\" y=\"{y:.1}\" text-anchor=\"middle\" class=\"ring-label\">PEERS</text>",
        y = cy - r_outer - 8.0,
    )
    .ok();
    if has_inner_ring {
        write!(
            svg,
            "<text x=\"{cx}\" y=\"{y:.1}\" text-anchor=\"middle\" class=\"ring-label\">CONTRACTS</text>",
            y = cy - r_inner - 8.0,
        )
        .ok();
    }

    let own_xy = own_location.map(|loc| loc_to_xy(loc, r_outer));

    // === Connection curves: YOU → peers ===
    // Stroke width scales with total bytes transferred to this peer,
    // giving a visual "data flow" indication.  Floor at 0.6 so even
    // idle peers are visible; ceiling at 3.0 for the busiest peer.
    // Gateway arcs and peer arcs are told apart by class (see style.css):
    // colours come from the design-language tokens so they follow the theme.
    if let Some((ox, oy)) = own_xy {
        // Find max transfer for relative scaling
        let max_xfer = peers
            .iter()
            .map(|p| p.bytes_sent.saturating_add(p.bytes_received))
            .max()
            .unwrap_or(1)
            .max(1);
        for p in peers {
            if let Some(ploc) = p.location {
                let (px, py) = loc_to_xy(ploc, r_outer);
                let total = p.bytes_sent.saturating_add(p.bytes_received);
                let sw = 0.6 + 2.4 * (total as f64 / max_xfer as f64);
                let class = if p.is_gateway {
                    "ring-arc ring-arc-gw"
                } else {
                    "ring-arc"
                };
                let path = curve_path(ox, oy, px, py, 0.55);
                write!(
                    svg,
                    "<path d=\"{path}\" class=\"{class}\" stroke-width=\"{sw:.1}\"/>"
                )
                .ok();
            }
        }
    }

    // Deterministic hash → ring location for placing contracts.
    // The instance id is a 32-byte content hash; we fold the
    // string form to a u64 and modulo onto [0, 1). Position is
    // stable across refreshes (same id → same dot location).
    let hash_to_loc = |s: &str| -> f64 {
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};
        let mut h = DefaultHasher::new();
        s.hash(&mut h);
        (h.finish() % 10_000) as f64 / 10_000.0
    };

    // === Hosted contracts on the inner ring (faint dots) ===
    //
    // Before drawing flagged-contract markers, draw ALL hosted
    // contracts as faint dim dots so the inner ring isn't visually
    // empty in healthy state. Hosted-contract data comes from the
    // Subscribed Contracts list (different source from governance,
    // which only carries flagged entries). A contract that's also
    // flagged will get a brighter overlay drawn on top below.
    //
    // This addresses the "inner ring looks broken" finding from the
    // UI feedback doc: operators saw the CONTRACTS wordmark with
    // no dots beneath it and assumed the renderer was unfinished.
    for c in hosted_contracts {
        let loc = hash_to_loc(&c.instance_id);
        let (kx, ky) = loc_to_xy(loc, r_inner);
        write!(
            svg,
            "<circle cx=\"{x:.1}\" cy=\"{y:.1}\" r=\"2.5\" class=\"ring-hosted\"><title>{title}</title></circle>",
            x = kx,
            y = ky,
            title = html_escape(&format!("{} (hosted)", c.key_short)),
        )
        .ok();
    }

    // === Peer dots on the outer ring ===
    for p in peers {
        if let Some(loc) = p.location {
            let (px, py) = loc_to_xy(loc, r_outer);
            // Gateways are ordinary peers on the same ring, set apart by a
            // hollow drawn marker rather than a separate colour.
            let class = if p.is_gateway {
                "ring-peer ring-peer-gw"
            } else {
                "ring-peer"
            };
            let kind = if p.is_gateway { "Gateway" } else { "Peer" };
            let addr = p.address.to_string();
            let title = format!("{kind} {addr} (loc {loc:.4})");
            write!(
                svg,
                "<a href=\"/peer/{href}\" class=\"ring-peer-link\"><title>{title}</title><circle cx=\"{px:.1}\" cy=\"{py:.1}\" r=\"4\" class=\"{class}\"/></a>",
                href = html_escape(&addr),
                title = html_escape(&title),
            )
            .ok();
        }
    }

    // === YOU marker, drawn last so it sits above everything ===
    if let Some(own_loc) = own_location {
        let (ox, oy) = loc_to_xy(own_loc, r_outer);
        write!(
            svg,
            "<g class=\"ring-self\"><title>You (loc {own_loc:.4})</title><circle cx=\"{ox:.1}\" cy=\"{oy:.1}\" r=\"6\" class=\"you-dot\"/><text x=\"{lx:.1}\" y=\"{ly:.1}\" text-anchor=\"middle\" class=\"you-label\">YOU</text></g>",
            lx = ox,
            ly = oy + 20.0,
        )
        .ok();
    }

    svg.push_str("</svg>");

    // Legend below the ring.
    svg.push_str(concat!(
        "<div class=\"ring-legend\">",
        "<span class=\"ring-key\"><span class=\"ring-dot ring-dot-self\"></span> You</span>",
        "<span class=\"ring-key\"><span class=\"ring-dot ring-dot-peer\"></span> Peer</span>",
        "<span class=\"ring-key\"><span class=\"ring-dot ring-dot-gw\"></span> Gateway</span>",
        "<span class=\"ring-key\"><span class=\"ring-dot ring-dot-contract-normal\"></span> Hosted</span>",
        "</div></div>",
    ));

    svg
}

/// What reaching a ceiling on the hosting card MEANS, which decides whether a
/// full bar is worth an operator's attention.
///
/// The "Closest limit" strip used to colour every axis from utilisation alone
/// (amber from 75%, red from 90%). That is right for a limit you are supposed
/// to stay under and wrong for a cache, which is supposed to be full. So the
/// strip was permanently red on exactly the peers doing the most useful work,
/// and red reads as "broken".
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum CeilingKind {
    /// A cache ceiling (contract state bytes, contract memory). Never coloured,
    /// at any utilisation, because both "full" and "a little over" are how a
    /// busy node normally runs:
    ///
    /// - contract state is trimmed back under its budget on every insert, so
    ///   it rests just below 100%;
    /// - contract memory is trimmed only after the ceiling has been exceeded
    ///   for ~2.5 minutes, so a node with summaries still arriving sits a
    ///   little over, trims back under, and goes over again.
    ///
    /// Being over is the eviction sweep's trigger, not a fault, and a
    /// subscribed contract is shed as a last resort, so the sweep is not
    /// blocked by everything being in use. (One corner does stay over for a
    /// while: a just-inserted contract larger than the whole budget is
    /// protected from the insert-time sweep and goes at the next periodic one.
    /// That is logged as a warning; it is not a reason to colour this axis for
    /// every busy node.) The strip says what is happening in words instead.
    Cache,
    /// An admission limit (disk). Reaching it refuses new writes, so
    /// approaching it is a real warning.
    Admission,
}

/// How the strip's bar is coloured.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LimitTone {
    Neutral,
    Warn,
    Danger,
}

impl LimitTone {
    fn css_colour(self) -> &'static str {
        match self {
            LimitTone::Neutral => "var(--text-muted, #888)",
            LimitTone::Warn => "var(--warn, #b8860b)",
            LimitTone::Danger => "var(--danger, #c0392b)",
        }
    }
}

/// Displayed percentage from which a [`CeilingKind::Admission`] axis turns amber.
const LIMIT_WARN_PCT: f64 = 75.0;
/// Displayed percentage from which a [`CeilingKind::Admission`] axis turns red.
const LIMIT_DANGER_PCT: f64 = 90.0;
/// A ceiling is met at this displayed percentage.
const LIMIT_FULL_PCT: f64 = 100.0;

/// One of the hosting card's independent ceilings, as ranked and rendered by
/// the "Closest limit" strip.
struct LimitAxis {
    name: &'static str,
    kind: CeilingKind,
    /// `used / budget`, unclamped.
    utilisation: f64,
    /// The axis in its own units, e.g. "508 of 508".
    detail: String,
    /// Hover text: what crossing this ceiling does.
    tooltip: &'static str,
    /// Visible text shown when the axis is over its limit.
    over_note: &'static str,
}

impl LimitAxis {
    /// The percentage as PRINTED. Colour thresholds are taken on this, not on
    /// the raw ratio: colouring from the raw value while printing a rounded
    /// one makes the two disagree at a boundary (89.6% prints as "90%" but
    /// would colour as 89), and an operator cannot tell a red 90% from an
    /// amber 90%.
    ///
    /// Not clamped. Over budget is a real, reachable state, and clamping
    /// rendered it as "150 of 100 (100%)", which contradicts itself and hides
    /// how far over the node is.
    fn shown_pct(&self) -> f64 {
        (self.utilisation * 100.0).round()
    }

    /// Strictly over the limit, judged on the raw ratio so it always agrees
    /// with the detail text: "509 of 508" is over even though it prints as
    /// "(100%)".
    fn is_over(&self) -> bool {
        self.utilisation > 1.0
    }

    fn tone(&self) -> LimitTone {
        match self.kind {
            CeilingKind::Cache => LimitTone::Neutral,
            CeilingKind::Admission => {
                let shown = self.shown_pct();
                if shown >= LIMIT_DANGER_PCT {
                    LimitTone::Danger
                } else if shown >= LIMIT_WARN_PCT {
                    LimitTone::Warn
                } else {
                    LimitTone::Neutral
                }
            }
        }
    }

    /// The sentence shown under the bar, if the axis is in a state a reader
    /// would otherwise have to interpret for themselves.
    fn note(&self) -> Option<&'static str> {
        // An admission limit already refuses growth AT its limit, not only
        // past it, so exactly-full gets the same sentence as over.
        let refusing = self.kind == CeilingKind::Admission && self.utilisation >= 1.0;
        if self.is_over() || refusing {
            return Some(self.over_note);
        }
        let shown = self.shown_pct();
        match self.kind {
            // Say it in words as well as by the absence of colour: a full bar
            // under the heading "Closest limit" still looks like a problem.
            // Only when it actually prints as full, so the sentence is never
            // attached to a bar that visibly has room.
            CeilingKind::Cache if shown >= LIMIT_FULL_PCT => Some(
                "Full is normal here: the node keeps as many contracts as fit and \
                 evicts the least-demanded to make room.",
            ),
            CeilingKind::Admission if shown >= LIMIT_DANGER_PCT => {
                Some("New writes are refused once this is full.")
            }
            CeilingKind::Cache | CeilingKind::Admission => None,
        }
    }

    fn render_strip(&self, lead: &str) -> String {
        let shown = self.shown_pct();
        // Only the bar WIDTH is capped: a fill cannot overflow its track.
        let bar_pct = (self.utilisation * 100.0).min(LIMIT_FULL_PCT);
        let note = self
            .note()
            .map(|n| format!(r#"<div class="hz-binding-note">{}</div>"#, html_escape(n)))
            .unwrap_or_default();
        format!(
            r#"<div class="hz-binding" title="{tooltip}"><div class="hz-binding-head">{lead}: <strong>{name}</strong>, {detail} ({shown:.0}%)</div><div class="hz-bar" role="img" aria-label="{name} at {shown:.0} percent of its limit"><span class="hz-bar-fill" style="width: {bar_pct:.1}%; background: {tone};"></span></div>{note}</div>"#,
            lead = html_escape(lead),
            name = html_escape(self.name),
            detail = html_escape(&self.detail),
            tooltip = html_escape(self.tooltip),
            tone = self.tone().css_colour(),
        )
    }
}

/// Build the demand-driven eviction card (#4642). Surfaces the
/// capability-relative budgets and the per-contract rows that the
/// subscriber-primary eviction sweep orders. Every value comes from
/// `Ring::dashboard_hosting_snapshot` reading the canonical hosting cache;
/// nothing is invented at render time. See `.claude/rules/hosting-invariants.md`.
///
/// The per-contract table shows `recency_seq`, NOT `keep_score` /
/// `predicted_demand`. The latter two are the demoted telemetry-only
/// Greedy-Dual estimator, which eviction does not read; presenting them as the
/// eviction score described a mechanism retired by the subscriber-primary
/// rework, and left the table sorted by a column it did not display (#4830).
/// `recency_seq` is the ordering input the cache actually sorts these rows by.
///
/// Hidden when the node hosts nothing (a fresh/idle node): the budget still
/// exists but there's nothing to retain, so the panel would just be noise.
pub fn build_hosting_card(snap: &Option<network_status::NetworkStatusSnapshot>) -> String {
    let Some(snap) = snap else {
        return String::new();
    };
    let h = &snap.hosting;
    if h.contract_count == 0 {
        return String::new();
    }

    let budget = h.budget_bytes.max(1);
    // NOT clamped to 100%. Over budget is the eviction trigger itself, so it
    // is a state the operator most needs to see accurately; clamping rendered
    // "150 B / 100 B (100%)", which contradicts its own numerator and hides
    // how far over the node is. (Found when the binding strip below started
    // reporting the true figure and the two disagreed: the clamp here
    // predates this change.)
    let used_pct = h.used_bytes as f64 / budget as f64 * 100.0;
    let headroom = h.budget_bytes.saturating_sub(h.used_bytes);

    // Which limit is actually closest? The card shows three ceilings, and
    // before this they were three flat rows of identical tiles with nothing
    // saying which one binds. On a real low-RAM peer that is not academic: a
    // measured framework node sat at 34% of its state-byte budget, 1% of its
    // disk budget, and 99.2% of its then contract-slot ceiling (since #5647 the
    // contract-memory ceiling), the one number
    // that mattered, rendered in the same muted grey as the two that had room
    // to spare.
    //
    // Utilisation is computed per axis and the highest wins. A budget of 0 is
    // "not configured / not yet measured", not "completely full", so those
    // axes are skipped rather than reported as 100%. The disk budget is the
    // real case: it is an `Option` because the tracker is unseeded early in a
    // node's life, and ranking an absent denominator as full would report a
    // phantom emergency on every fresh start.
    //
    // For the contract-memory axis this is defensive: its budget ends in
    // `.max(MIN_RESIDENT_OVERHEAD_BUDGET_BYTES)` (64 MiB) in
    // `resident_overhead_budget_for`, the only production source. The setter
    // does not clamp, so 0 is unreachable by call-site convention, not by
    // construction.
    let axis_utilisation = |used: u64, budget: u64| -> Option<f64> {
        (budget > 0).then(|| used as f64 / budget as f64)
    };
    // Each axis carries a note saying what CROSSING it actually does:
    //   - contract state: crossing triggers unified eviction on the DiskBytes axis.
    //   - contract memory: crossing triggers unified eviction on the ResidentMemBytes axis.
    //   - disk: bounds total on-disk usage (state + WASM + compile cache) via write
    //     admission gates and sets the live state ceiling (`disk_budget - wasm - compile_cache`).
    let mut axes: Vec<LimitAxis> = Vec::new();
    if let Some(u) = axis_utilisation(h.used_bytes, h.budget_bytes) {
        axes.push(LimitAxis {
            name: "contract state",
            kind: CeilingKind::Cache,
            utilisation: u,
            detail: format!(
                "{} of {}",
                format_bytes(h.used_bytes),
                format_bytes(h.budget_bytes)
            ),
            tooltip: "Crossing this triggers an eviction sweep.",
            over_note: "Over the limit, which is how eviction is triggered: the node is \
             shedding its least-demanded contracts to get back under.",
        });
    }
    if let (Some(used), Some(disk_budget)) = (h.disk_total_bytes, h.disk_budget_bytes) {
        if let Some(u) = axis_utilisation(used, disk_budget) {
            axes.push(LimitAxis {
                name: "disk",
                kind: CeilingKind::Admission,
                utilisation: u,
                detail: format!("{} of {}", format_bytes(used), format_bytes(disk_budget)),
                tooltip: "Filling this rejects new writes: the disk admission gates refuse \
                 state and WASM growth once the projected total would exceed the \
                 budget. The live contract-state eviction ceiling tracks disk budget \
                 minus WASM and compile-cache bytes.",
                over_note: "At its limit, so new writes are being refused.",
            });
        }
    }
    if let Some(u) = axis_utilisation(h.resident_overhead_bytes, h.resident_overhead_budget_bytes) {
        axes.push(LimitAxis {
            name: "contract memory",
            kind: CeilingKind::Cache,
            utilisation: u,
            detail: format!(
                "{} of {}",
                format_bytes(h.resident_overhead_bytes),
                format_bytes(h.resident_overhead_budget_bytes)
            ),
            tooltip: "Memory hosted contracts hold to stay up to date (neighbours' \
             summaries plus per-entry metadata). Crossing this triggers unified \
             eviction on the resident-memory axis.",
            over_note: "A little over is normal while summaries arrive; the unified \
             solver sheds the lowest-value unsubscribed contracts on sweep to get \
             back under.",
        });
    }
    if let Some(u) = axis_utilisation(h.tier0_contract_count, h.tier0_count_cap) {
        axes.push(LimitAxis {
            name: "tier-0 contracts",
            kind: CeilingKind::Cache,
            utilisation: u,
            detail: format!("{} of {}", h.tier0_contract_count, h.tier0_count_cap),
            tooltip: "Hard bound on unsubscribed (Tier 0) hosted contracts derived from \
             protocol digest and advertisement limits. Subscribed contracts are never \
             counted against this ceiling.",
            over_note: "Over the Tier-0 count bound; the node is pacing down lowest-value \
             unsubscribed contracts across sweeps while keeping subscribed copies.",
        });
    }
    // Cost pressure (#4861) is deliberately absent: it is a sustained-rate
    // condition on a single offending contract, not a utilisation ratio, so it
    // has no comparable denominator to rank against these four.
    //
    // The closest axis is always shown. Any OTHER axis that is in a warning
    // state is shown as well: a cache axis renders neutral however full it is,
    // so a full contract-memory ceiling would otherwise outrank, and hide, a disk at
    // 95%, which is the one axis here where nearly-full is a real problem.
    axes.sort_by(|a, b| b.utilisation.total_cmp(&a.utilisation));
    let binding: String = axes
        .iter()
        .enumerate()
        .filter(|(i, axis)| *i == 0 || axis.tone() != LimitTone::Neutral)
        .map(|(i, axis)| {
            let lead = if i == 0 {
                "Closest limit"
            } else if axis.is_over() {
                "Also over its limit"
            } else {
                "Also near its limit"
            };
            axis.render_strip(lead)
        })
        .collect();

    // Deliberately NOT coloured. This used to go red whenever it was non-zero,
    // as "the miscalibration alarm (#4338)". But it is a lifetime counter that
    // increments for any evicted contract read twice or more over its whole
    // residency, however long ago. So on a node running at its ceiling it is
    // non-zero after a while and stays that way, which made the tile
    // permanently red on a healthy peer. The signal `HostingCacheStats`
    // documents is a rising RATE against budget evictions, and a bare count
    // cannot show a rate; the tile beside it gives the denominator.
    let recently_read_value = h.evictions_of_recently_read_total.to_string();

    // Per-contract table, bounded. Rows arrive from the cache already sorted
    // ascending by `(recency_seq, key)`, so `recency_seq` is the column that
    // explains each row's position, and it is the one shown. `keep_score` and
    // `predicted_demand` are the DEMOTED telemetry-only estimator: eviction
    // reads neither, so rendering them here as though they ranked anything
    // described a mechanism that was retired by the subscriber-primary rework
    // (#4830). They are gone from this projection entirely: they survive only
    // on the cache-side `HostedContract`, where they still drive the
    // Greedy-Dual `eviction_floor` ratchet.
    //
    // Caveat the footer states rather than hides: the cache-side sort is only
    // the ordering WITHIN the zero-subscriber tier. `victim_order` ranks
    // local-subscription count and downstream-subscriber count above recency,
    // and those counts are computed transiently during the sweep. The cache
    // cannot see them, so they are not available to render.
    //
    // The "next to evict" badge marks the first EVICTION-ELIGIBLE row. A
    // contract still in use (a local client / downstream subscriber) is ordered
    // LAST by the sweep (shed only as a last resort when nothing with fewer
    // subscribers is eligible), so it is not the common-case next victim.
    // `is_eviction_eligible` reflects that (not in use; there is no longer a
    // `min_ttl` age gate). When nothing is currently eligible (every hosted
    // contract is in use), no row is badged.
    const MAX_ROWS: usize = 20;
    let next_victim_idx = h.contracts.iter().position(|c| c.eviction_eligible);
    let mut rows = String::new();
    // Known apps are listed wherever they rank, so the cut never drops the
    // contracts a reader can recognise by name.
    let listed: Vec<_> = h
        .contracts
        .iter()
        .enumerate()
        .filter(|(i, c)| *i < MAX_ROWS || known_app_name(&c.key_full).is_some())
        .collect();
    for &(i, c) in &listed {
        let next_badge = if Some(i) == next_victim_idx {
            r#" <span class="hz-badge hz-next" title="First eviction-eligible contract (not pinned by a local client or downstream subscriber) in the sweep's order: the over-budget sweep would evict this one first.">next to evict</span>"#
        } else {
            ""
        };
        // `recency_seq` is a per-run monotonic sequence, not a timestamp, and
        // it is the EVICTION recency clock rather than a pure last-read time:
        // `record_abandonment` also stamps a fresh seq when a contract loses
        // its last subscriber, deliberately granting a grace period so a
        // just-unsubscribed contract is not evicted on a stale read accrued
        // while it sat in the subscription tier. Labelling this column "last
        // access" would therefore be wrong. 0 means the clock has not been set
        // since this process started (including every entry reloaded from disk
        // at startup), which is why so many rows read "never" after a restart.
        let recency = if c.recency_seq == 0 {
            r#"<span style="color: var(--text-muted, #888);">never</span>"#.to_string()
        } else {
            c.recency_seq.to_string()
        };
        // A contract pinned by a local client or downstream subscriber is
        // ordered LAST by the real sweep, but the cache-side sort this table
        // shows cannot see subscriber counts, so a pinned, never-read contract
        // lands at the top reading "never", looking exactly like the most
        // evictable row. Mark it, or the ordering caveat in the footer is the
        // only thing standing between the operator and the wrong conclusion.
        let pin_badge = if c.eviction_eligible {
            ""
        } else {
            r#" <span class="fresh-pill use-active" title="Pinned by a local client or downstream subscriber. The sweep evicts these last, regardless of this row's position.">in use</span>"#
        };
        rows.push_str(&format!(
            r#"<tr><td title="{full}" data-sort="{full}"><a href="/contract/{full}" class="key-link">{named_key}</a><button type="button" class="copy-key" data-copy="{full}" title="Copy contract key" aria-label="Copy contract key">⧉</button>{next}{pin}</td><td class="right" data-sort="{seq}">{recency}</td><td class="right" data-sort="{size}">{size_fmt}</td><td class="right" data-sort="{reads}">{reads}</td></tr>"#,
            full = html_escape(&c.key_full),
            named_key = named_key_html(&c.key_full, &c.key_short),
            next = next_badge,
            pin = pin_badge,
            seq = c.recency_seq,
            recency = recency,
            size = c.size_bytes,
            size_fmt = format_bytes(c.size_bytes),
            reads = c.read_count,
        ));
    }
    let shown = (h.contracts.len()).min(MAX_ROWS);
    let added = listed.len() - shown;
    let footer = if (h.contract_count as usize) > listed.len() {
        let added = if added > 0 {
            format!(", plus {added} from the Apps tab")
        } else {
            String::new()
        };
        format!(
            r#"<p class="empty" style="margin: 0.4rem 0.9rem 0.6rem; font-size: 0.78rem; color: var(--text-muted, #888);">Showing {shown} of {total} hosted contracts, lowest unified net score first (recency tiebreak shown){added}. That recency clock is set by a real GET or PUT and also when a contract loses its last subscriber. Contracts with a local client or downstream subscriber sit in higher priority tiers and are evicted last, so this table reflects the eviction order only among contracts with no subscribers.</p>"#,
            shown = shown,
            added = added,
            total = h.contract_count,
        )
    } else {
        String::new()
    };

    // On-disk usage tiles (#4683/#4702 follow-up): `None` renders "measuring…"
    // so an unseeded disk tracker (early startup) is visually distinct from
    // genuine zero usage, mirroring the `hosting_disk_*` telemetry gate.
    const MEASURING: &str = "measuring…";
    let disk_used_value = match h.disk_total_bytes {
        Some(total) => format_bytes(total),
        None => MEASURING.to_string(),
    };
    // #5007: the breakdown also shows the MEASURED database directory and the
    // webapp cache. Neither is part of "disk used" (#5853 tracks charging
    // them), so the tooltip says so; the database figure is the one that shows
    // dead space, since state bytes live inside it.
    let disk_breakdown_title = match (
        h.disk_state_bytes,
        h.disk_wasm_bytes,
        h.disk_compile_cache_bytes,
    ) {
        (Some(state), Some(wasm), Some(cache)) => {
            // Either reported gauge is `None` until its directory has been
            // read once; say so rather than hiding the budgeted breakdown.
            let db = match h.disk_db_bytes {
                Some(db) => format!(
                    "{} (about {} more than state: dead space, other tables, \
                     database overhead and any migration backup)",
                    format_bytes(db),
                    format_bytes(db.saturating_sub(state)),
                ),
                None => "not measured".to_string(),
            };
            let webapp = h
                .disk_webapp_cache_bytes
                .map_or_else(|| "not measured".to_string(), format_bytes);
            format!(
                "State: {state} · WASM: {wasm} · Compile cache: {cache}. Measured \
                 but not counted in disk used: database file: {db} · Webapp \
                 cache (shared by every node run as this user): {webapp}",
                state = format_bytes(state),
                wasm = format_bytes(wasm),
                cache = format_bytes(cache),
            )
        }
        _ => "Disk tracker not yet seeded".to_string(),
    };
    let disk_budget_value = match h.disk_budget_bytes {
        Some(budget) => format_bytes(budget),
        None => MEASURING.to_string(),
    };
    let disk_headroom_value = match (h.disk_total_bytes, h.disk_budget_bytes) {
        (Some(used), Some(budget)) => format_bytes(budget.saturating_sub(used)),
        _ => MEASURING.to_string(),
    };

    // The state-byte tile was labelled "RAM used" until 2026-09. It is not RAM:
    // `used_bytes` is `HostingCacheStats::current_bytes`, the tracked contract
    // STATE bytes on disk, bounded by what WASM code and compile cache leave of the disk budget
    // (or an explicit `--max-hosting-storage` cap). Resident memory overhead is
    // tracked independently in the Contract memory row below.
    let state_tooltip = format!(
        "Contract STATE bytes, not the node's resident memory. The node tracks {used} \
         of stored contract state against a {budget} ceiling bounded by the disk budget \
         (available disk less WASM code and compile cache, or an explicit \
         --max-hosting-storage override). Resident memory overhead is tracked separately.",
        used = format_bytes(h.used_bytes),
        budget = format_bytes(h.budget_bytes),
    );

    let memory_tooltip = format!(
        "Memory hosted contracts hold in RAM to stay up to date (neighbour summaries \
         plus fixed per-entry metadata), sized automatically at 1/8 of the host/cgroup \
         memory limit. Currently {used} of {budget}.",
        used = format_bytes(h.resident_overhead_bytes),
        budget = format_bytes(h.resident_overhead_budget_bytes),
    );

    let mem_evictions = h.evictions_by_axis[crate::ring::ResourceAxis::ResidentMemBytes.index()];
    let cost_evictions = h.evictions_by_axis
        [crate::ring::ResourceAxis::UpdateCpuMicrosPerSec.index()]
    .saturating_add(
        h.evictions_by_axis[crate::ring::ResourceAxis::FanoutBandwidthBytesPerSec.index()],
    )
    .saturating_add(h.evictions_by_axis[crate::ring::ResourceAxis::UpdateMsgRatePerSec.index()]);
    let tier0_count_evictions =
        h.evictions_by_axis[crate::ring::ResourceAxis::Tier0ContractCount.index()];
    let alt_skill_display = match h.alt_retrievability_skill {
        Some(skill) => format!("{skill:+.2} ({} obs)", h.alt_retrievability_samples),
        None => format!("warming up ({} obs)", h.alt_retrievability_samples),
    };
    let active_shadow_axes = h.shadow_prices.iter().filter(|&&p| p > 0.0).count();
    let shadow_tooltip = format!(
        "Lagrangian dual shadow prices [disk={:.3e}, mem={:.3e}, cpu={:.3e}, bw={:.3e}, msgs={:.3e}, tier0_count={:.3e}]. \
         Victim tiers [unsub={}, down_sub={}, local_sub={}]. All shadow prices zero when all 6 ceilings have headroom.",
        h.shadow_prices[crate::ring::ResourceAxis::DiskBytes.index()],
        h.shadow_prices[crate::ring::ResourceAxis::ResidentMemBytes.index()],
        h.shadow_prices[crate::ring::ResourceAxis::UpdateCpuMicrosPerSec.index()],
        h.shadow_prices[crate::ring::ResourceAxis::FanoutBandwidthBytesPerSec.index()],
        h.shadow_prices[crate::ring::ResourceAxis::UpdateMsgRatePerSec.index()],
        h.shadow_prices[crate::ring::ResourceAxis::Tier0ContractCount.index()],
        h.evictions_by_tier[crate::ring::SubscriptionTier::Unsubscribed.index()],
        h.evictions_by_tier[crate::ring::SubscriptionTier::DownstreamSubscribed.index()],
        h.evictions_by_tier[crate::ring::SubscriptionTier::LocalSubscribed.index()],
    );

    format!(
        r##"<div class="card">
            <div class="card-header"><h2>Contracts this node hosts</h2></div>
            <p class="note">Your node keeps copies of contracts so that other people can reach them. When it runs short of room, it drops the least useful copies first and keeps the ones someone is subscribed to for as long as it can.</p>
            <details class="diagnostics-muted" id="hosting-explainer">
                <summary>How the node decides what to keep</summary>
                <p>Retention uses one unified 6-axis optimization decision across contract state bytes on disk, the memory hosted contracts hold in RAM, ongoing update work (CPU, fan-out bandwidth, and update message rate), and the Tier-0 (unsubscribed) contract count bound. When all ceilings have headroom, zero contracts are evicted. Under pressure, unsubscribed contracts are ranked by expected retrievability loss minus shadow-priced resource cost, while subscribed contracts stay protected in higher priority tiers and are never counted against the Tier-0 count bound.</p>
                <p>State headroom and disk headroom are usually the same number, because the limit on contract state is the disk budget less the space used by contract code and its compile cache. They can differ when the operator sets <code>--max-hosting-storage</code> or the disk is nearly full.</p>
            </details>
            {binding}
            <div class="g-verdict-row">
                <div class="g-norms">
                    <div class="g-norm" title="{state_tooltip}"><div class="g-norm-label">Contract state</div><div class="g-norm-value">{used} / {budget} ({pct:.0}%)</div></div>
                    <div class="g-norm"><div class="g-norm-label">State headroom</div><div class="g-norm-value">{headroom}</div></div>
                    <div class="g-norm" title="Total hosted contracts ({tier0_count} unsubscribed / {tier0_cap} Tier-0 bound; {tier0_count_evictions} count-bound evictions)."><div class="g-norm-label">Hosted</div><div class="g-norm-value">{count}</div></div>
                    <div class="g-norm" title="{shadow_tooltip}"><div class="g-norm-label">Evictions ({active_shadow_axes} tight)</div><div class="g-norm-value">{budget_evictions}</div></div>
                    <div class="g-norm" title="Evictions of a contract that had been read at least twice while this node held it."><div class="g-norm-label">Evicted w/ demand</div><div class="g-norm-value">{recently_read}</div></div>
                </div>
            </div>
            <div class="g-verdict-row">
                <div class="g-norms">
                    <div class="g-norm" title="{disk_breakdown_title}"><div class="g-norm-label">Disk used</div><div class="g-norm-value">{disk_used}</div></div>
                    <div class="g-norm"><div class="g-norm-label">Disk budget</div><div class="g-norm-value">{disk_budget}</div></div>
                    <div class="g-norm"><div class="g-norm-label">Disk headroom</div><div class="g-norm-value">{disk_headroom}</div></div>
                    <div class="g-norm" title="Passive transit offers declined without displacing subscribed or higher-value incumbents."><div class="g-norm-label">Offers declined</div><div class="g-norm-value">{offers_declined}</div></div>
                </div>
            </div>
            <div class="g-verdict-row">
                <div class="g-norms">
                    <div class="g-norm" title="{memory_tooltip}"><div class="g-norm-label">Contract memory</div><div class="g-norm-value">{memory_used} / {memory_budget}</div></div>
                    <div class="g-norm"><div class="g-norm-label">Memory headroom</div><div class="g-norm-value">{memory_headroom}</div></div>
                    <div class="g-norm" title="Evictions driven primarily by the resident memory axis."><div class="g-norm-label">Memory-axis evictions</div><div class="g-norm-value">{mem_evictions}</div></div>
                    <div class="g-norm" title="Evictions driven primarily by update CPU, fan-out bandwidth, or update message rate."><div class="g-norm-label">Cost-axis evictions</div><div class="g-norm-value">{cost_evictions}</div></div>
                    <div class="g-norm" title="Prequential Brier skill of the monotone PAV P_alt(d) estimator on unhosted forwarded GETs."><div class="g-norm-label">P_alt(d) skill</div><div class="g-norm-value">{alt_skill}</div></div>
                </div>
            </div>
            <div class="table-wrap">
                <table class="sortable" data-table-id="hosting">
                    <thead><tr><th data-sort-type="text"><button type="button" class="sort-btn">Contract</button></th><th class="right" data-sort-type="num" title="Per-run recency tiebreak sequence used when unified net scores tie."><button type="button" class="sort-btn">Recency</button></th><th class="right" data-sort-type="num"><button type="button" class="sort-btn">Size</button></th><th class="right" data-sort-type="num"><button type="button" class="sort-btn">Reads</button></th></tr></thead>
                    <tbody>{rows}</tbody>
                </table>
            </div>
            {footer}
        </div>"##,
        binding = binding,
        state_tooltip = html_escape(&state_tooltip),
        used = format_bytes(h.used_bytes),
        budget = format_bytes(h.budget_bytes),
        pct = used_pct,
        headroom = format_bytes(headroom),
        count = h.contract_count,
        tier0_count = h.tier0_contract_count,
        tier0_cap = h.tier0_count_cap,
        tier0_count_evictions = tier0_count_evictions,
        shadow_tooltip = html_escape(&shadow_tooltip),
        active_shadow_axes = active_shadow_axes,
        budget_evictions = h.budget_evictions_total,
        recently_read = recently_read_value,
        disk_breakdown_title = html_escape(&disk_breakdown_title),
        disk_used = disk_used_value,
        disk_budget = disk_budget_value,
        disk_headroom = disk_headroom_value,
        offers_declined = h.offer_declined_total,
        memory_tooltip = html_escape(&memory_tooltip),
        memory_used = format_bytes(h.resident_overhead_bytes),
        memory_budget = format_bytes(h.resident_overhead_budget_bytes),
        memory_headroom = format_bytes(
            h.resident_overhead_budget_bytes
                .saturating_sub(h.resident_overhead_bytes)
        ),
        mem_evictions = mem_evictions,
        cost_evictions = cost_evictions,
        alt_skill = alt_skill_display,
        rows = rows,
        footer = footer,
    )
}

/// Contract ban-list card (#4302). Surfaces the canonical
/// `Ring::contract_ban_list` so operators can see which contracts this node
/// refuses, and why.
///
/// Two concrete asks from the issue: a count tile ("N contracts on ban
/// list") and a per-entry list (key, reason, time remaining). The
/// governance-state-machine drill-down is deferred (the ban list stores
/// only the current entry, not the transition history that led to it).
///
/// The card is hidden while the list is empty, which today is always: only
/// tests call `ContractBanList::ban` (the governance reaper that used to is
/// gone, and the operator command in #4274 is not built). It used to render
/// regardless and call the mechanism "active and currently idle" (#4830).
/// Every value here comes from the ban list's own accessors via the provider
/// closure; nothing is invented at render time.
pub fn build_ban_list_card(snap: &Option<network_status::NetworkStatusSnapshot>) -> String {
    let Some(snap) = snap else {
        return String::new();
    };
    let b = &snap.ban_list;
    if b.entries.is_empty() {
        return String::new();
    }

    let plural = |n: usize| if n == 1 { "contract" } else { "contracts" };

    // Capacity-rejection note: only shown when non-zero, so the common
    // case stays uncluttered. A non-zero value is the operator's signal
    // that the bounded list (MAX_BANNED_CONTRACTS) is overflowing.
    let capacity_note = if b.capacity_rejected_total > 0 {
        format!(
            r#"<p class="empty" style="margin: 0 0.9rem 0.6rem; font-size: 0.82rem; color: var(--danger, #c0392b);">{n} ban{s} rejected: list at capacity.</p>"#,
            n = b.capacity_rejected_total,
            s = if b.capacity_rejected_total == 1 {
                ""
            } else {
                "s"
            },
        )
    } else {
        String::new()
    };

    let body = {
        let mut rows = String::new();
        for e in &b.entries {
            let reason_txt = match e.reason {
                // The MAD auto-ban path is dormant (governance default-Off,
                // being replaced by demand-driven eviction, #4296/#4642), so
                // in practice only the operator path produces live entries.
                network_status::BanReasonSnapshot::AutoMad => "auto (legacy governance, dormant)",
                network_status::BanReasonSnapshot::Operator => "operator",
            };
            let remaining = if e.expires_in_secs == 0 {
                "lifting".to_string()
            } else {
                format!("{} left", format_duration(e.expires_in_secs))
            };
            // html_escape the contract id even though instance ids are
            // base58 (no HTML metacharacters today): defense-in-depth so
            // the row stays safe if the id format ever changes.
            write!(
                rows,
                r#"<tr><td class="mono">{id}</td><td>{reason}</td><td>{remaining}</td></tr>"#,
                id = html_escape(&e.instance_id),
                reason = reason_txt,
                remaining = html_escape(&remaining),
            )
            .ok();
        }
        format!(
            r#"<table class="data-table">
                <thead><tr><th>Contract</th><th>Reason</th><th>Expires</th></tr></thead>
                <tbody>{rows}</tbody>
            </table>"#
        )
    };

    format!(
        r##"<div class="card">
            <div class="card-header"><h2>Contract Ban List</h2></div>
            <div class="g-verdict-row">
                <div class="g-norms">
                    <div class="g-norm"><div class="g-norm-label">On ban list</div><div class="g-norm-value">{count}</div></div>
                </div>
                <p class="empty" style="margin: 0; padding: 0.4rem 0.9rem; font-size: 0.9rem;">{count} {n_word} currently banned at this node.</p>
            </div>
            {capacity_note}
            {body}
        </div>"##,
        count = b.count,
        n_word = plural(b.count),
        capacity_note = capacity_note,
        body = body,
    )
}

pub fn build_contracts_card(snap: &Option<network_status::NetworkStatusSnapshot>) -> String {
    let Some(snap) = snap else {
        return String::new();
    };
    if snap.contracts.is_empty() {
        if snap.open_connections > 0 {
            return r#"<div class="card">
                <h2>Subscribed Contracts</h2>
                <p class="empty">No active subscriptions</p>
            </div>"#
                .to_string();
        }
        return String::new();
    }

    let mut rows = String::new();
    for c in &snap.contracts {
        let last_update = c
            .last_updated_secs
            .map(format_ago)
            .unwrap_or_else(|| "-".to_string());
        let last_update_sort = c.last_updated_secs.unwrap_or(u64::MAX);
        // Freshness / demand cell (replaces the retired MAD-governance
        // column). `is_receiving_updates` is the REAL per-contract freshness
        // signal: only an active subscription keeps the cached state current
        // (is_hosting is NOT a freshness signal, PR #3699). `in_use` shows
        // whether real demand (a local client or a downstream subscriber)
        // pins the contract, vs. a network-only subscription with no reader.
        let (fresh_class, fresh_label) = if c.is_receiving_updates {
            ("fresh-ok", "fresh")
        } else {
            ("fresh-stale", "stale")
        };
        let (use_class, use_label) = if c.in_use {
            ("use-active", "in use")
        } else {
            ("use-idle", "idle")
        };
        // Sort healthiest-first: freshness weighs more than in-use demand.
        let fresh_sort = (c.is_receiving_updates as u8) * 2 + (c.in_use as u8);
        rows.push_str(&format!(
            r#"<tr><td title="{full}" data-sort="{full}"><a href="/contract/{full}" class="key-link">{named_key}</a><button type="button" class="copy-key" data-copy="{full}" title="Copy contract key" aria-label="Copy contract key">⧉</button></td><td data-sort="{fresh_sort}"><span class="fresh-pill {fresh_class}">{fresh_label}</span> <span class="fresh-pill {use_class}">{use_label}</span></td><td data-sort="{sub_secs}">{subscribed}</td><td data-sort="{last_sort}">{last_update}</td></tr>"#,
            full = html_escape(&c.key_full),
            named_key = named_key_html(&c.key_full, &c.key_short),
            fresh_sort = fresh_sort,
            fresh_class = fresh_class,
            fresh_label = fresh_label,
            use_class = use_class,
            use_label = use_label,
            sub_secs = c.subscribed_secs,
            subscribed = format_ago(c.subscribed_secs),
            last_sort = last_update_sort,
            last_update = last_update,
        ));
    }

    format!(
        r#"<div class="card">
            <h2>Subscribed Contracts</h2>
            {filter_controls}
            <div class="table-wrap">
                <table class="sortable" data-table-id="contracts">
                    <thead><tr><th data-sort-type="text"><button type="button" class="sort-btn">Contract</button></th><th data-sort-type="num"><button type="button" class="sort-btn">Freshness</button></th><th data-sort-type="num"><button type="button" class="sort-btn">Subscribed</button></th><th data-sort-type="num"><button type="button" class="sort-btn">Last Update</button></th></tr></thead>
                    <tbody>{rows}</tbody>
                </table>
            </div>
        </div>"#,
        filter_controls = table_filter_controls("contracts", "contracts"),
        rows = rows,
    )
}

pub fn build_ops_card(snap: &Option<network_status::NetworkStatusSnapshot>) -> String {
    let Some(snap) = snap else {
        return String::new();
    };
    let ops = &snap.op_stats;
    if ops.total() == 0 && snap.open_connections == 0 {
        return String::new();
    }

    fn op_cell(name: &str, ok: u32, fail: u32) -> String {
        format!(
            r#"<div class="op-cell">
                <div class="op-name">{name}</div>
                <div><span class="op-ok">{ok}</span> <span class="op-fail">{fail}</span></div>
            </div>"#,
            name = name,
            ok = ok,
            fail = fail,
        )
    }

    // UPDATE cell: show received broadcast count (single number) since
    // subscription-streamed updates are push-based and don't have success/failure.
    // If there are also routed updates (with success/fail), show both.
    let update_cell = {
        let routed = ops.updates.0 + ops.updates.1;
        let received = ops.updates_received;
        if routed > 0 {
            // Both routed and received
            format!(
                r#"<div class="op-cell">
                    <div class="op-name">UPDATE</div>
                    <div><span class="op-ok">{ok}</span> <span class="op-fail">{fail}</span></div>
                    <div class="op-received">{recv} received</div>
                </div>"#,
                ok = ops.updates.0,
                fail = ops.updates.1,
                recv = received,
            )
        } else {
            // Only received (common for subscriber nodes)
            format!(
                r#"<div class="op-cell">
                    <div class="op-name">UPDATE</div>
                    <div class="op-count">{recv}</div>
                </div>"#,
                recv = received,
            )
        }
    };

    format!(
        r#"<div class="card">
            <h2>Operations</h2>
            <div class="op-grid">
                {get}{put}{update}{subscribe}
            </div>
        </div>"#,
        get = op_cell("GET", ops.gets.0, ops.gets.1),
        put = op_cell("PUT", ops.puts.0, ops.puts.1),
        update = update_cell,
        subscribe = {
            // Show the active subscription count as the primary metric. The
            // operation count is client SUBSCRIBE requests only: lease renewals
            // and sub-operations are not recorded (see `record_op_result`).
            let active = snap.contracts.len() as u32;
            let total_ops = ops.subscribes.0.saturating_add(ops.subscribes.1);
            if total_ops > 0 {
                format!(
                    r#"<div class="op-cell">
                        <div class="op-name">SUBSCRIBE</div>
                        <div class="op-count">{active} active</div>
                        <div class="op-received">{total_ops} ops</div>
                    </div>"#,
                )
            } else {
                format!(
                    r#"<div class="op-cell">
                        <div class="op-name">SUBSCRIBE</div>
                        <div class="op-count">{active} active</div>
                    </div>"#,
                )
            }
        },
    )
}
