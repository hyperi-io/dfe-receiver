// Project:   dfe-receiver
// File:      src/server/wec/watch.rs
// Purpose:   What a replica logs and counts about the Windows hosts it serves
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! Log lines and metrics about hosts, each line at a pace no host can drive.

use std::collections::{HashMap, HashSet};
use std::hash::Hash;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;
use tokio::time::Instant;
use tracing::{error, info, warn};

use super::identity::{Reason, Refusal, Rows, SignIn};
use super::kerberos::Age;
use super::{Missing, Sender};

pub(super) const HOUR: Duration = Duration::from_hours(1);
pub(super) const DAY: Duration = Duration::from_hours(24);
/// How long a host that was asked to sign in has before it is reported.
const TOKEN_WAIT: Duration = Duration::from_mins(1);
/// The most addresses waited on at once, since nobody vouches for them.
const MOST: usize = 10_000;
/// How soon before its end a host's certificate is counted as expiring.
const EXPIRING_SECS: i64 = 14 * 86_400;
/// How soon before its end a CA is reported, once a day.
const CA_ENDING_SECS: i64 = 30 * 86_400;

/// What a host and this listener agreed on.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Agreed {
    pub(super) sign_in: SignIn,
    /// `1.2` or `1.3`.
    pub(super) tls: &'static str,
    pub(super) key_exchange: String,
    /// The algorithm of the certificate we gave it.
    pub(super) signature: &'static str,
}

/// A host: its row's credential id, empty for one no row took, and its name.
pub(super) type HostKey = (Arc<str>, Arc<str>);
pub(super) type Hosts = Arc<Mutex<HashMap<HostKey, Host>>>;

/// What this replica knows of one host.
pub(super) struct Host {
    /// The connections it has open.
    pub(super) open: usize,
    agreed: Option<Agreed>,
    /// When its certificate ends, in Unix seconds.
    expires: Option<i64>,
    seen: Instant,
    /// When each kind of line about it was last due.
    said: HashMap<&'static str, Instant>,
    /// What it dropped, by subscription.
    dropped: HashMap<Box<str>, Dropped>,
}

/// The events a host dropped from one subscription.
#[derive(Default)]
struct Dropped {
    /// The newest total it gave.
    total: Option<u64>,
    /// Whether it dropped any since the last line.
    is_new: bool,
    said: Option<Instant>,
}

impl Dropped {
    /// Log the newest total where it dropped more, at most once an hour.
    fn say(&mut self, host: &str, subscription: &str) {
        if self.is_new && self.said.is_none_or(|last| last.elapsed() >= HOUR) {
            self.is_new = false;
            self.said = Some(Instant::now());
            let total = self.total;
            warn!(host, subscription, total, "wec: a host dropped events");
        }
    }
}

impl Default for Host {
    fn default() -> Self {
        Self {
            open: 0,
            agreed: None,
            expires: None,
            seen: Instant::now(),
            said: HashMap::new(),
            dropped: HashMap::new(),
        }
    }
}

/// Whether the line `kind` was last due over `every` ago, by `said`.
fn due<K: Eq + Hash>(said: &mut HashMap<K, Instant>, kind: K, every: Duration) -> bool {
    let now = Instant::now();
    let due = said.get(&kind).is_none_or(|last| now - *last >= every);
    if due {
        said.insert(kind, now);
    }
    due
}

/// One replica's memory of what it has said.
#[derive(Default)]
pub(super) struct Watch {
    /// Lines about a row, a listener or no host by name.
    said: Mutex<HashMap<(String, &'static str), Instant>>,
    asked: Mutex<HashMap<IpAddr, Instant>>,
    pub(super) hosts: Hosts,
    opened: Mutex<HashSet<(Arc<str>, &'static str)>>,
    /// The credentials whose row takes no host.
    closed: Mutex<HashSet<String>>,
}

impl Watch {
    /// Whether the line `kind` about `whom` was last due over `every` ago.
    pub(super) fn due(&self, whom: &str, kind: &'static str, every: Duration) -> bool {
        due(&mut self.said.lock(), (whom.to_owned(), kind), every)
    }

    /// The same for a host that has proved its name, once an hour.
    pub(super) fn host_due(&self, credential: &Arc<str>, host: &str, kind: &'static str) -> bool {
        let mut hosts = self.hosts.lock();
        let known = hosts
            .entry((Arc::clone(credential), host.into()))
            .or_default();
        known.seen = Instant::now();
        due(&mut known.said, kind, HOUR)
    }

    /// Count and log a host turned away.
    pub(super) fn refused(&self, sign_in: SignIn, refusal: &Refusal, peer: IpAddr) {
        if refusal.reason == Reason::NoToken {
            let mut asked = self.asked.lock();
            if asked.len() < MOST {
                asked.entry(peer).or_insert_with(Instant::now);
            }
            return;
        }
        self.asked.lock().remove(&peer);
        let reason = refusal.reason.label();
        count_refused(sign_in, reason);
        let host = refusal.host.as_deref();
        // Whoever has no name yet shares one line, so nobody can use them up.
        let is_due = || match host {
            Some(host) => self.host_due(&"".into(), host, reason),
            None => self.due("", reason, HOUR),
        };
        // A host brings a new ticket by itself.
        if refusal.reason != Reason::Expired && is_due() {
            let host = host.unwrap_or_default();
            // As a field, which has its line breaks escaped.
            let detail = &*refusal.detail;
            if refusal.reason == Reason::Unbound {
                error!(host, reason, detail, "wec: turned a host away");
            } else {
                warn!(host, reason, peer = %peer, detail, "wec: turned a host away");
            }
        }
        if refusal.reason == Reason::Key
            && self.opened.lock().is_empty()
            && self.due("", "never_opened", DAY)
        {
            error!(
                "wec: no key has opened a ticket yet. Check the realm, the account and the \
                 password against the setup script's check value"
            );
        }
    }

    /// Count a good sign-in, and log the host when it's new or agreed on
    /// something else than last time.
    pub(super) fn signed_in(&self, host: &HostKey, peer: IpAddr, agreed: &Agreed) {
        self.asked.lock().remove(&peer);
        metrics::counter!(
            "receiver_wec_sign_ins_total",
            "method" => agreed.sign_in.label(),
            "tls" => agreed.tls,
            "key_exchange" => agreed.key_exchange.clone(),
            "signature" => agreed.signature,
        )
        .increment(1);
        let mut hosts = self.hosts.lock();
        let known = hosts.entry(host.clone()).or_default();
        known.seen = Instant::now();
        if known.agreed.as_ref() == Some(agreed) {
            return;
        }
        let (host, method) = (&host.1, agreed.sign_in.label());
        let (tls, key_exchange) = (agreed.tls, &agreed.key_exchange);
        match &known.agreed {
            Some(was) => info!(
                "wec host {host}: {method}, TLS {} -> {tls}, {} -> {key_exchange}",
                was.tls, was.key_exchange
            ),
            None => info!("wec host {host}: {method}, TLS {tls}, {key_exchange}"),
        }
        known.agreed = Some(agreed.clone());
    }

    /// `host` asked `credential` for its subscriptions with a certificate that ends at
    /// `expires`. After a renewal it goes on delivering with the one before, so a
    /// batch says nothing of what it has.
    pub(super) fn renewed(&self, credential: &Arc<str>, host: &str, expires: Option<i64>) {
        let key = (Arc::clone(credential), host.into());
        self.hosts.lock().entry(key).or_default().expires = expires;
    }

    /// `sender` says it dropped an event, once for each of `totals`, which are how many
    /// it had since `subscription` began.
    pub(super) fn dropped(&self, sender: &Sender, subscription: &str, totals: &[Option<u64>]) {
        if totals.is_empty() {
            return;
        }
        let name = subscription.to_owned();
        metrics::counter!("receiver_wec_dropped_events_total", "subscription" => name)
            .increment(totals.len() as u64);
        let key = (Arc::clone(&sender.credential), Arc::clone(&sender.host));
        let mut hosts = self.hosts.lock();
        let known = hosts.entry(key).or_default();
        known.seen = Instant::now();
        let own = known.dropped.entry(subscription.into()).or_default();
        own.total = totals.iter().rev().find_map(|total| *total).or(own.total);
        own.is_new = true;
        own.say(&sender.host, subscription);
    }

    /// A key of `credential` opened a ticket. The first is the proof the directory
    /// has the same password.
    pub(super) fn opened(&self, credential: &Arc<str>, age: Age) {
        let password = age.label();
        #[expect(clippy::cast_precision_loss, reason = "a Unix time")]
        last_use(credential, age, jiff::Timestamp::now().as_second() as f64);
        let first = self
            .opened
            .lock()
            .insert((Arc::clone(credential), password));
        if first {
            info!(row = %credential, age = password, "wec: the first ticket opened");
        }
    }

    /// Log the check value of each key `rows` has and `before` hadn't, and
    /// count the passwords of each row.
    pub(super) fn passwords(&self, rows: &Rows, before: &Rows) {
        for (at, realm) in rows.realms().iter().enumerate() {
            let Some(credential) = rows.credential(at) else {
                continue;
            };
            let known = |key| before.realms().iter().any(|old| old.keys.contains(key));
            for key in realm.keys.iter().filter(|key| !known(key)) {
                info!(
                    row = %credential,
                    account = realm.account,
                    age = key.age.label(),
                    check = key.check,
                    "wec: a password loaded. The setup script's check value has to be the same"
                );
                self.opened.lock().retain(|(own, _)| *own != credential);
                for age in [Age::Current, Age::Previous] {
                    last_use(&credential, age, 0.0);
                }
            }
            let has = |age| u8::from(realm.keys.iter().any(|key| key.age == age));
            metrics::gauge!(
                "receiver_wec_kerberos_passwords_loaded",
                "credential" => credential.to_string(),
            )
            .set(has(Age::Current) + has(Age::Previous));
        }
    }

    /// Report whether `credential`'s secret or CAs could be used, and whether its
    /// row is open whatever came of that.
    pub(super) fn reloaded(&self, credential: &str, error: Option<&str>, is_open: bool) {
        metrics::gauge!("receiver_wec_reload_failed", "credential" => credential.to_owned())
            .set(u8::from(error.is_some()));
        let was_closed = {
            let mut closed = self.closed.lock();
            if is_open {
                closed.remove(credential)
            } else {
                closed.insert(credential.to_owned());
                false
            }
        };
        if was_closed {
            info!(row = credential, "wec: a closed row is open");
        }
        match error {
            Some(error) if is_open && self.due(credential, "reload", DAY) => {
                error!(row = credential, error, "wec: a row keeps what it had");
            }
            Some(error) if !is_open && self.due(credential, "closed_row", DAY) => {
                error!(
                    row = credential,
                    error, "wec: a row is closed, and takes no host"
                );
            }
            _ => {}
        }
    }

    /// Report the hosts that send less than they should.
    pub(super) fn missing(&self, missing: Missing) {
        let (hosts, one) = missing.no_security;
        #[expect(clippy::cast_precision_loss, reason = "a count of hosts")]
        metrics::gauge!("receiver_wec_hosts_without_security").set(hosts as f64);
        if let Some(one) = one
            && self.due("", "no_security", HOUR)
        {
            warn!(
                hosts,
                one = %one,
                "wec: hosts that call have sent no Security event for a day, one of them this. \
                 Look for event 101 in its event forwarding log. NETWORK SERVICE can read \
                 Security only after a restart"
            );
        }
        let (hosts, last) = missing.silent;
        #[expect(clippy::cast_precision_loss, reason = "a count of hosts")]
        metrics::gauge!("receiver_wec_hosts_silent").set(hosts as f64);
        if let Some(last) = last
            && self.due("", "quiet", HOUR)
        {
            warn!(hosts, last = %last, "wec: hosts have stopped sending, the last of them this one");
        }
    }

    /// Report how long the CAs of each row have left.
    pub(super) fn cas(&self, rows: &Rows) {
        for (credential, ends) in rows.ca_ends() {
            let left = ends - jiff::Timestamp::now().as_second();
            #[expect(clippy::cast_precision_loss, reason = "seconds for a gauge")]
            metrics::gauge!("receiver_wec_ca_expiry_seconds", "credential" => credential.to_owned())
                .set(left as f64);
            if left < CA_ENDING_SECS && self.due(credential, "ca", DAY) {
                warn!(
                    row = credential,
                    days = left / 86_400,
                    "wec: a CA in ca_files ends soon"
                );
            }
        }
    }

    /// Report the addresses asked to sign in that haven't, and what hosts dropped since
    /// their last line. Forget each host unseen for longer than `after`, and count the
    /// certificates about to end.
    pub(super) fn sweep(&self, after: Duration) {
        let mut silent = Vec::new();
        self.asked.lock().retain(|peer, at| {
            let waiting = at.elapsed() < TOKEN_WAIT;
            if !waiting {
                silent.push(*peer);
            }
            waiting
        });
        let reason = Reason::NoToken.label();
        for peer in silent {
            count_refused(SignIn::Kerberos, reason);
            if self.due("", "silent", HOUR) {
                warn!(
                    peer = %peer,
                    reason,
                    "wec: nothing from this address brought the ticket it was asked for. Look \
                     for a missing service name, a CNAME or a disabled account"
                );
            }
        }
        let soon = jiff::Timestamp::now().as_second() + EXPIRING_SECS;
        let mut hosts = self.hosts.lock();
        for ((_, name), host) in hosts.iter_mut() {
            for (subscription, dropped) in &mut host.dropped {
                dropped.say(name, subscription);
            }
        }
        hosts.retain(|_, host| host.open > 0 || host.seen.elapsed() <= after);
        let expiring = hosts
            .values()
            .filter(|host| host.expires.is_some_and(|end| end < soon))
            .count();
        #[expect(clippy::cast_precision_loss, reason = "a count of hosts")]
        metrics::gauge!("receiver_wec_host_certificates_expiring").set(expiring as f64);
    }
}

fn last_use(credential: &Arc<str>, age: Age, at: f64) {
    metrics::gauge!(
        "receiver_wec_kerberos_last_use_seconds",
        "credential" => credential.to_string(),
        "password" => age.label(),
    )
    .set(at);
}

fn count_refused(sign_in: SignIn, reason: &'static str) {
    metrics::counter!(
        "receiver_wec_sign_in_refused_total",
        "method" => sign_in.label(),
        "reason" => reason,
    )
    .increment(1);
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::metrics::testing::capture_logs;

    const PEER: IpAddr = IpAddr::V4(std::net::Ipv4Addr::new(192, 0, 2, 7));

    fn refusal(reason: Reason) -> Refusal {
        Refusal::new(reason, "why").from("srv1.corp.acme.example")
    }

    #[tokio::test(start_paused = true)]
    async fn a_refusal_is_logged_once_an_hour_for_each_host_and_reason() {
        let logs = capture_logs();
        let lines = || logs.text().matches("turned a host away").count();
        let watch = Watch::default();
        for _ in 0..3 {
            watch.refused(SignIn::Kerberos, &refusal(Reason::Binding), PEER);
        }
        assert_eq!(lines(), 1);
        watch.refused(SignIn::Kerberos, &refusal(Reason::Denied), PEER);
        assert_eq!(lines(), 2, "another reason");
        watch.refused(SignIn::Kerberos, &refusal(Reason::Expired), PEER);
        assert_eq!(lines(), 2, "a host with an old ticket gets a new one");
        tokio::time::advance(HOUR).await;
        watch.refused(SignIn::Kerberos, &refusal(Reason::Binding), PEER);
        assert_eq!(lines(), 3);
        let broken = Refusal::new(Reason::Realm, "one\ntwo").from("SRV1.corp.acme.example");
        watch.refused(SignIn::Kerberos, &broken, PEER);
        assert!(logs.text().contains("one\\ntwo"), "{}", logs.text());

        // Addresses with no name share one line for each reason, however many.
        for last in 0..=255 {
            let peer = IpAddr::V4(std::net::Ipv4Addr::new(192, 0, 2, last));
            watch.refused(SignIn::Kerberos, &Refusal::new(Reason::Key, "why"), peer);
        }
        assert_eq!(lines(), 5);
        assert!(
            watch.said.lock().len() <= 2,
            "the line, and that no key opened one"
        );
        watch.reloaded("acme-windows", Some("no such file"), false);
        assert!(logs.text().contains("a row is closed"));
        assert_eq!(watch.hosts.lock().len(), 1);
        watch.sweep(HOUR);
        assert_eq!(watch.hosts.lock().len(), 1, "seen within the hour");
        tokio::time::advance(HOUR + TOKEN_WAIT).await;
        watch.sweep(HOUR);
        assert!(watch.hosts.lock().is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn a_host_asked_for_a_ticket_is_reported_when_none_comes() {
        let logs = capture_logs();
        let brought_none = || logs.text().contains("nothing from this address");
        let agreed = Agreed {
            sign_in: SignIn::Kerberos,
            tls: "1.3",
            key_exchange: "secp384r1".to_owned(),
            signature: "ecdsa",
        };
        let watch = Watch::default();
        watch.refused(SignIn::Kerberos, &refusal(Reason::NoToken), PEER);
        let host: HostKey = ("acme-windows".into(), "srv1.corp.acme.example".into());
        watch.signed_in(&host, PEER, &agreed);
        tokio::time::advance(TOKEN_WAIT).await;
        watch.sweep(DAY);
        assert!(!brought_none(), "it signed in");

        watch.refused(SignIn::Kerberos, &refusal(Reason::NoToken), PEER);
        watch.refused(SignIn::Kerberos, &refusal(Reason::NoTicket), PEER);
        tokio::time::advance(TOKEN_WAIT).await;
        watch.sweep(DAY);
        assert!(!brought_none(), "it brought NTLM");

        watch.refused(SignIn::Kerberos, &refusal(Reason::NoToken), PEER);
        watch.sweep(DAY);
        assert!(!brought_none(), "it has a minute");
        tokio::time::advance(TOKEN_WAIT).await;
        watch.sweep(DAY);
        assert!(brought_none());

        let older = Agreed {
            tls: "1.2",
            ..agreed
        };
        watch.renewed(&host.0, &host.1, Some(7));
        watch.signed_in(&host, PEER, &older);
        assert!(logs.text().contains("TLS 1.3 -> 1.2"), "{}", logs.text());
        let expires = watch.hosts.lock()[&host].expires;
        assert_eq!(
            expires,
            Some(7),
            "a delivery says nothing of its certificate"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn dropped_events_are_said_with_the_newest_total() {
        let logs = capture_logs();
        let watch = Watch::default();
        let sender = Sender {
            credential: "acme-windows".into(),
            host: "srv1.corp.acme.example".into(),
            machine: "srv1".into(),
        };
        let mut from = 0;
        let mut says = |want: &str| {
            let said = logs.text().split_off(from);
            from += said.len();
            assert_eq!(
                said.lines().count(),
                usize::from(!want.is_empty()),
                "{said}"
            );
            assert!(said.contains(want), "{want}: {said}");
        };
        watch.dropped(&sender, "windows", &[]);
        says("");
        watch.dropped(&sender, "windows", &[Some(5), Some(6)]);
        says("total=6");
        watch.dropped(&sender, "sysmon", &[Some(2)]);
        says("total=2");
        watch.dropped(&sender, "windows", &[Some(41)]);
        watch.dropped(&sender, "windows", &[Some(42), None]);
        watch.sweep(DAY);
        says("");
        tokio::time::advance(HOUR).await;
        watch.sweep(DAY);
        says("total=42");
        tokio::time::advance(HOUR).await;
        watch.sweep(DAY);
        says("");
    }

    #[test]
    fn a_row_that_closes_and_one_that_opens_are_each_said_once() {
        let logs = capture_logs();
        let watch = Watch::default();
        // (whether it can be read, whether it's open, the line)
        let steps = [
            (true, true, ""),
            (false, false, "a row is closed"),
            (false, false, ""),
            (true, true, "a closed row is open"),
            (true, true, ""),
            (false, true, "a row keeps what it had"),
        ];
        for (is_read, is_open, want) in steps {
            let before = logs.text().len();
            let error = (!is_read).then_some("no such file");
            watch.reloaded("acme-windows", error, is_open);
            let said = logs.text().split_off(before);
            assert_eq!(said.is_empty(), want.is_empty(), "{said}");
            assert!(said.contains(want), "{said}");
        }
    }
}
