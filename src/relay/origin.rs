// Project:   dfe-receiver
// File:      src/relay/origin.rs
// Purpose:   Which site a relay's record came from
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The site a relay's record came from: what the headers on it say, held to
//! the sites its sender may name.

use crate::relay::block::{HOPS_HEADER, SITE_HEADER};
use crate::relay::site::{Fault, Site};
use crate::tenancy::{Bindings, is_credential_id};

/// Most receivers that pass a record on before it's a loop.
pub const MAX_HOPS: u64 = 8;

/// What the headers of a record say of where it came from.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum Claim {
    /// No header: the record is its sender's own.
    #[default]
    Own,
    /// A site its sender passes records on for.
    Of {
        /// The site's name.
        site: String,
        /// How many receivers have passed the record on.
        hops: u64,
    },
    /// Headers no receiver writes.
    Broken,
}

impl Claim {
    /// The claim in `headers`, each a name and its value where that is text.
    /// Any other header is skipped.
    pub fn read(headers: impl IntoIterator<Item = (String, Option<String>)>) -> Self {
        let (mut site, mut hops) = (None, None);
        for (name, value) in headers {
            let found = match name.as_str() {
                SITE_HEADER => &mut site,
                HOPS_HEADER => &mut hops,
                _ => continue,
            };
            if found.replace(value).is_some() {
                return Self::Broken;
            }
        }
        let hops = hops.map(|hops| hops.as_deref().and_then(count));
        match (site, hops) {
            (None, None) => Self::Own,
            (Some(Some(site)), Some(Some(hops))) if is_credential_id(&site) => {
                Self::Of { site, hops }
            }
            _ => Self::Broken,
        }
    }
}

/// The whole number above zero in `digits`, one past a `u64` as the largest.
fn count(digits: &str) -> Option<u64> {
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let hops = digits.parse().unwrap_or(u64::MAX);
    (hops > 0).then_some(hops)
}

/// The site a record is judged and counted as.
#[derive(Debug, Clone, Copy)]
pub struct Origin<'a> {
    /// The site's name. It's the sender's own where the claim is refused.
    pub name: &'a str,
    /// What that site may write.
    pub site: &'a Site,
    /// How many receivers have passed the record on, 0 where nothing says.
    pub hops: u64,
    /// Why the claim is refused.
    pub fault: Option<Fault>,
}

impl<'a> Origin<'a> {
    /// The origin of a record with `claim`, from the site `own` whose
    /// credential is `sender`.
    #[must_use]
    pub fn of(bindings: &'a Bindings, sender: &'a str, own: &'a Site, claim: &'a Claim) -> Self {
        let senders = |hops: u64, fault: Option<Fault>| Self {
            name: sender,
            site: own,
            hops,
            fault,
        };
        let (site, hops) = match claim {
            Claim::Own => return senders(0, None),
            Claim::Broken => return senders(0, Some(Fault::BadSite)),
            Claim::Of { site, hops } => (site, *hops),
        };
        let looped = (hops > MAX_HOPS).then_some(Fault::Loop);
        let listed = own.forwards(site).then(|| bindings.site_named(site));
        match listed.flatten() {
            Some(named) => Self {
                name: site,
                site: named,
                hops,
                fault: looped,
            },
            None => senders(hops, looped.or(Some(Fault::BadSite))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{IngestBindingsConfig, OrgBinding};
    use crate::relay::config::{RelayBinding, RelayWrites};

    /// `site-a` and `site-b` send through `middle`, and `site-c` directly.
    fn bindings() -> Bindings {
        let mut config = IngestBindingsConfig::default();
        for (id, forwards) in [
            ("middle", &["site-a", "site-b"][..]),
            ("site-a", &[]),
            ("site-b", &[]),
            ("site-c", &[]),
        ] {
            let relay = RelayBinding {
                writes: vec![RelayWrites {
                    org: format!("org-{id}"),
                    sources: vec!["web".into()],
                }],
                forwards: forwards.iter().map(ToString::to_string).collect(),
            };
            let binding = OrgBinding {
                relay: Some(relay),
                ..OrgBinding::default()
            };
            config.credentials.insert(id.into(), binding);
        }
        Bindings::new(&config, "default")
    }

    /// The site a record with `headers` from `sender` is judged as, its hops and
    /// what is wrong with it.
    fn judge(sender: &str, headers: &[(&str, &str)]) -> (String, u64, Option<Fault>) {
        let bindings = bindings();
        let headers = headers.iter();
        let claim = Claim::read(headers.map(|(k, v)| ((*k).into(), Some((*v).into()))));
        let own = bindings.site_named(sender).expect("a site");
        let origin = Origin::of(&bindings, sender, own, &claim);
        // The pairs are those of the site it's judged as.
        let org = format!("org-{}", origin.name);
        assert!(origin.site.pair(&org, "web").is_some(), "{claim:?}");
        (origin.name.to_owned(), origin.hops, origin.fault)
    }

    #[test]
    fn a_record_is_its_named_sites_where_its_sender_may_name_it() {
        const SITE: &str = SITE_HEADER;
        const HOPS: &str = HOPS_HEADER;
        let a = (SITE, "site-a");
        let one = (HOPS, "1");
        for (case, headers, name, hops) in [
            ("none", vec![], "middle", 0),
            ("another header", vec![("severity", "INFO")], "middle", 0),
            ("a listed site", vec![a, one], "site-a", 1),
            (
                "hops first",
                vec![(HOPS, "2"), (SITE, "site-b")],
                "site-b",
                2,
            ),
            ("8 hops", vec![a, (HOPS, "8")], "site-a", 8),
        ] {
            assert_eq!(
                judge("middle", &headers),
                (name.into(), hops, None),
                "{case}"
            );
        }

        let past_u64 = "9".repeat(30);
        for (case, headers, name, hops) in [
            ("9 hops", vec![a, (HOPS, "9")], "site-a", 9),
            (
                "off the list",
                vec![(SITE, "site-c"), (HOPS, "9")],
                "middle",
                9,
            ),
            ("past a u64", vec![a, (HOPS, &past_u64)], "site-a", u64::MAX),
        ] {
            let expected = (name.into(), hops, Some(Fault::Loop));
            assert_eq!(judge("middle", &headers), expected, "{case}");
        }

        let (longest, too_long) = ("a".repeat(128), "a".repeat(129));
        // The hops are 0 where the two headers can't be read.
        for (case, headers, hops) in [
            ("off the list", vec![(SITE, "site-c"), one], 1),
            ("no such site", vec![(SITE, &longest), one], 1),
            ("itself", vec![(SITE, "middle"), one], 1),
            ("another case", vec![(SITE, "Site-A"), one], 1),
            ("the site twice", vec![a, a, one], 0),
            ("the hops twice", vec![a, one, one], 0),
            ("empty", vec![(SITE, ""), one], 0),
            ("too long", vec![(SITE, &too_long), one], 0),
            ("two in one", vec![(SITE, "site-a,site-b"), one], 0),
            ("hops with no site", vec![one], 0),
            ("a site with no hops", vec![a], 0),
            ("no hops yet", vec![a, (HOPS, "0")], 0),
            ("not a number", vec![a, (HOPS, "one")], 0),
            ("a sign", vec![a, (HOPS, "+1")], 0),
            ("empty hops", vec![a, (HOPS, "")], 0),
        ] {
            let expected = ("middle".into(), hops, Some(Fault::BadSite));
            assert_eq!(judge("middle", &headers), expected, "{case}");
        }

        // A site with an empty `forwards` names nobody, itself included.
        for named in ["site-a", "site-b"] {
            let expected = ("site-a".into(), 1, Some(Fault::BadSite));
            assert_eq!(judge("site-a", &[(SITE, named), one]), expected, "{named}");
        }

        for not_text in [SITE, HOPS] {
            let headers = [a, one].map(|(name, value)| {
                let value = (name != not_text).then(|| value.to_owned());
                (name.to_owned(), value)
            });
            assert_eq!(Claim::read(headers), Claim::Broken, "{not_text}");
        }
    }
}
