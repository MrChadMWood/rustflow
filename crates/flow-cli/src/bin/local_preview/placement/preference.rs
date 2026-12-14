//! Advisory scheduling within one configured runner, never claim authority.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Mutex,
};

pub(in crate::runner) struct Preference {
    preferred: BTreeMap<String, usize>,
    workers: Mutex<Vec<Availability>>,
}

#[derive(Clone, Copy, PartialEq)]
enum Availability {
    Idle,
    Working(usize),
    Stopped,
}

impl Preference {
    // Worker indices are the same sorted online slots as the launched cohort.
    pub(super) fn new(
        eligible: &BTreeMap<String, BTreeSet<String>>,
        preferences: &BTreeMap<String, String>,
    ) -> Option<Self> {
        let mut preferred = BTreeMap::new();
        for (index, (slot, tasks)) in eligible.iter().enumerate() {
            for task in tasks {
                if preferences.get(task) == Some(slot) {
                    preferred.insert(task.clone(), index);
                }
            }
        }
        (!preferred.is_empty()).then(|| Self {
            preferred,
            workers: Mutex::new(vec![Availability::Idle; eligible.len()]),
        })
    }

    pub(in crate::runner) fn worker(&self, index: usize) -> RankedWorker<'_> {
        RankedWorker { rank: self, index }
    }
}

pub(in crate::runner) struct RankedWorker<'a> {
    rank: &'a Preference,
    index: usize,
}

impl RankedWorker<'_> {
    // Only invoked after the worker and task have passed the ordinary local
    // eligibility filter. Holding this guard does not imply a native claim.
    pub(in crate::runner) fn consider(
        &self,
        task: &str,
        index: usize,
    ) -> Option<Consideration<'_>> {
        let mut state = self.rank.workers.lock().expect("availability");
        let working = Availability::Working(index);
        if let Some(&preferred) = self.rank.preferred.get(task)
            && preferred != self.index
            && (state[preferred] == Availability::Idle || state[preferred] == working)
        {
            return None;
        }
        state[self.index] = working;
        Some(Consideration(self))
    }

    fn set(&self, availability: Availability) {
        // Also clear availability during unwinding.
        self.rank
            .workers
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())[self.index] = availability;
    }
}

impl Drop for RankedWorker<'_> {
    fn drop(&mut self) {
        self.set(Availability::Stopped);
    }
}

pub(in crate::runner) struct Consideration<'a>(&'a RankedWorker<'a>);

impl Drop for Consideration<'_> {
    fn drop(&mut self) {
        self.0.set(Availability::Idle);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_online_eligible_preferences_order_claim_candidates() {
        let eligible = BTreeMap::from([
            (
                "a".into(),
                BTreeSet::from(["shared".into(), "other".into()]),
            ),
            ("z".into(), BTreeSet::from(["shared".into(), "held".into()])),
        ]);
        let rank = Preference::new(
            &eligible,
            &BTreeMap::from([
                ("shared".into(), "z".into()),
                ("held".into(), "a".into()),
                ("other".into(), "offline".into()),
            ]),
        )
        .unwrap();
        let first = rank.worker(0);
        let preferred = rank.worker(1);
        assert!(first.consider("shared", 0).is_none());
        {
            let _considering = preferred.consider("shared", 0).unwrap();
            assert!(first.consider("shared", 0).is_none());
        }
        {
            let _busy = preferred.consider("held", 1).unwrap();
            assert!(first.consider("shared", 0).is_some());
        }
        assert!(first.consider("shared", 0).is_none());
        drop(preferred);
        assert!(first.consider("shared", 0).is_some());
        assert!(first.consider("other", 2).is_some());
        assert_eq!(rank.preferred, BTreeMap::from([("shared".into(), 1)]));
    }
}
