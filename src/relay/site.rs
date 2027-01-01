// Project:   dfe-receiver
// File:      src/relay/site.rs
// Purpose:   What a site's records must hold
// Language:  Rust
//
// License:   BUSL-1.1
// Copyright: (c) 2026 HYPERI PTY LIMITED

//! The pairs of org and source a site may write, and what is wrong with a
//! record that isn't taken.

use rustc_hash::{FxHashMap, FxHashSet};

use crate::relay::config::RelayBinding;

/// Most bytes in one record. A block with a longer one is refused.
pub const MAX_RECORD: usize = 900 * 1024;

/// The pairs one site may write, and the sites it may name.
#[derive(Debug, Clone, Default)]
pub struct Site {
    /// The sources of each org.
    writes: FxHashMap<Box<str>, FxHashSet<Box<str>>>,
    forwards: FxHashSet<Box<str>>,
}

impl Site {
    /// The site `binding` describes.
    #[must_use]
    pub fn new(binding: &RelayBinding) -> Self {
        let mut orgs: FxHashMap<Box<str>, FxHashSet<Box<str>>> = FxHashMap::default();
        for writes in &binding.writes {
            orgs.entry(writes.org.as_str().into())
                .or_default()
                .extend(writes.sources.iter().map(|source| source.as_str().into()));
        }
        let forwards = binding.forwards.iter().map(|site| site.as_str().into());
        Self {
            writes: orgs,
            forwards: forwards.collect(),
        }
    }

    /// Whether the site may pass on records of the site `name`.
    #[must_use]
    pub fn forwards(&self, name: &str) -> bool {
        self.forwards.contains(name)
    }

    /// `org` and `source` as the config spells them, where the site may write
    /// that pair.
    #[must_use]
    pub fn pair(&self, org: &str, source: &str) -> Option<(&str, &str)> {
        let (org, sources) = self.writes.get_key_value(org)?;
        Some((org, sources.get(source)?))
    }

    /// Whether the site may write to `org` and from `source`, each checked
    /// where it's given and as a pair where both are.
    #[must_use]
    pub fn may_name(&self, org: Option<&str>, source: Option<&str>) -> bool {
        match (org, source) {
            (Some(org), Some(source)) => self.pair(org, source).is_some(),
            (Some(org), None) => self.writes.contains_key(org),
            (None, Some(source)) => self.writes.values().any(|sources| sources.contains(source)),
            (None, None) => true,
        }
    }
}

/// Why a record is dead-lettered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Fault {
    /// Not a JSON object, nested too deep, or refused by `validation`.
    Invalid,
    /// A reserved field is in the record twice.
    RepeatedKey,
    /// `_org_id` is missing, empty or not a string.
    NoOrg,
    /// `_source` is missing, empty or not a string.
    NoSource,
    /// The site may not write this pair of org and source.
    NotAllowed,
    /// A destination refused it for good.
    Destination,
    /// Its headers name no site its sender may pass on.
    BadSite,
    /// Too many receivers have passed it on.
    Loop,
    /// The same of a dead letter, which is then dropped.
    LoopEnded,
}

impl Fault {
    /// Every fault, in the order they are declared.
    const ALL: [Self; 9] = [
        Self::Invalid,
        Self::RepeatedKey,
        Self::NoOrg,
        Self::NoSource,
        Self::NotAllowed,
        Self::Destination,
        Self::BadSite,
        Self::Loop,
        Self::LoopEnded,
    ];

    /// The `reason` it is counted under.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            Self::Invalid => "invalid",
            Self::RepeatedKey => "repeated_key",
            Self::NoOrg => "org_missing",
            Self::NoSource => "source_missing",
            Self::NotAllowed => "not_allowed",
            Self::Destination => "destination",
            Self::BadSite => "bad_site",
            Self::Loop => "loop",
            Self::LoopEnded => "loop_ended",
        }
    }

    /// What the dead letter says of it.
    #[must_use]
    pub const fn reason(self) -> &'static str {
        match self {
            Self::Invalid => "relayed record is not a valid JSON object",
            Self::RepeatedKey => "relayed record holds a reserved field twice",
            Self::NoOrg => "relayed record has no _org_id",
            Self::NoSource => "relayed record has no _source",
            Self::NotAllowed => "relayed record's _org_id and _source are not on its site's list",
            Self::Destination => "a destination refused the relayed record",
            Self::BadSite => "relayed record names a site its sender may not pass on",
            Self::Loop | Self::LoopEnded => "relayed record was passed on by too many receivers",
        }
    }
}

/// How many records of a block had each fault.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Faults([u64; Fault::ALL.len()]);

impl Faults {
    /// Count one more record with `fault`.
    pub fn add(&mut self, fault: Fault) {
        self.0[fault as usize] += 1;
    }

    /// Each fault and how many records had it.
    pub fn iter(&self) -> impl Iterator<Item = (Fault, u64)> {
        Fault::ALL.into_iter().zip(self.0)
    }

    /// Records with any fault.
    #[must_use]
    pub fn total(&self) -> u64 {
        self.0.iter().sum()
    }
}

/// What became of one site's records of a block.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Tally {
    /// The site's name.
    pub site: Box<str>,
    /// How many records it has in the block.
    pub records: u64,
    /// What was wrong with those that are dead-lettered.
    pub faults: Faults,
    /// How many are its own dead letters.
    pub letters: u64,
}

impl Tally {
    /// The tally of `site`, with no record.
    #[must_use]
    pub fn new(site: &str) -> Self {
        Self {
            site: site.into(),
            ..Self::default()
        }
    }
}

/// The [`Tally`] of each site with a record in a block.
#[derive(Debug, Clone, Default)]
pub struct Tallies {
    sites: Vec<Tally>,
    /// The index in `sites` of each record's site, in the block's order.
    owners: Vec<usize>,
}

impl Tallies {
    /// Count the block's next record as `site`'s.
    pub fn add(&mut self, site: &str) {
        // Records of one site come in runs.
        let last = self.owners.last().copied();
        let last = last.filter(|at| *self.sites[*at].site == *site);
        let found = last.or_else(|| self.sites.iter().position(|tally| *tally.site == *site));
        let at = found.unwrap_or_else(|| {
            self.sites.push(Tally::new(site));
            self.sites.len() - 1
        });
        self.sites[at].records += 1;
        self.owners.push(at);
    }

    /// Count `fault` against the site of the record at `record`.
    pub fn fault(&mut self, record: usize, fault: Fault) {
        if let Some(tally) = self.owner(record) {
            tally.faults.add(fault);
        }
    }

    /// Count the record at `record` as its site's own dead letter.
    pub fn letter(&mut self, record: usize) {
        if let Some(tally) = self.owner(record) {
            tally.letters += 1;
        }
    }

    /// Each site's tally.
    pub fn iter(&self) -> impl Iterator<Item = &Tally> {
        self.sites.iter()
    }

    fn owner(&mut self, record: usize) -> Option<&mut Tally> {
        self.sites.get_mut(*self.owners.get(record)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::relay::config::RelayWrites;

    #[test]
    fn a_site_writes_the_pairs_on_its_list_alone() {
        let writes = |org: &str, sources: &[&str]| RelayWrites {
            org: org.into(),
            sources: sources.iter().map(ToString::to_string).collect(),
        };
        let site = Site::new(&RelayBinding {
            writes: vec![
                writes("acme", &["web"]),
                writes("beta", &["dns"]),
                writes("acme", &["mail"]),
            ],
            forwards: Vec::new(),
        });
        for (org, source, allowed) in [
            ("acme", "web", true),
            ("acme", "mail", true),
            ("beta", "dns", true),
            ("acme", "dns", false),
            ("beta", "web", false),
            ("other", "web", false),
            ("ACME", "web", false),
        ] {
            let pair = allowed.then_some((org, source));
            assert_eq!(site.pair(org, source), pair, "{org}/{source}");
            let named = site.may_name(Some(org), Some(source));
            assert_eq!(named, allowed, "{org}/{source}");
        }
        for (org, source, allowed) in [
            (None, None, true),
            (Some("beta"), None, true),
            (Some("other"), None, false),
            (None, Some("mail"), true),
            (None, Some("syslog"), false),
        ] {
            assert_eq!(site.may_name(org, source), allowed, "{org:?}/{source:?}");
        }
    }

    #[test]
    fn each_fault_is_counted_under_its_own_label() {
        let mut faults = Faults::default();
        for fault in Fault::ALL {
            for _ in 0..=fault as usize {
                faults.add(fault);
            }
        }
        for ((fault, records), expected) in faults.iter().zip(1..) {
            assert_eq!(records, expected, "{}", fault.label());
        }
        assert_eq!(faults.total(), 45);
        let labels: FxHashSet<&str> = Fault::ALL.iter().map(|fault| fault.label()).collect();
        assert_eq!(labels.len(), Fault::ALL.len());
    }

    #[test]
    fn each_record_of_a_block_is_counted_under_its_own_site() {
        let mut tallies = Tallies::default();
        for site in ["site-a", "site-a", "middle", "site-b", "site-a"] {
            tallies.add(site);
        }
        tallies.fault(2, Fault::Loop);
        tallies.fault(4, Fault::NotAllowed);
        tallies.letter(1);
        // Not a record of the block.
        tallies.fault(5, Fault::Invalid);
        let found = tallies.iter().map(|tally| {
            let faults = tally.faults.iter().filter(|(_, count)| *count > 0);
            let faults: Vec<Fault> = faults.map(|(fault, _)| fault).collect();
            (&*tally.site, tally.records, tally.letters, faults)
        });
        let expected = [
            ("site-a", 3, 1, vec![Fault::NotAllowed]),
            ("middle", 1, 0, vec![Fault::Loop]),
            ("site-b", 1, 0, vec![]),
        ];
        assert_eq!(found.collect::<Vec<_>>(), expected);
    }
}
