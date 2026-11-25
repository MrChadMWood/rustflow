//! Opt-in logical work counters for the frontier scaling example.
//! Calls and their arguments disappear entirely without the feature.

macro_rules! count {
    ($name:literal) => {
        $crate::frontier_observer::count!($name, 1)
    };
    ($name:literal, $amount:expr) => {
        #[cfg(feature = "frontier-observer")]
        $crate::frontier_observer::add($name, $amount);
    };
}
pub(crate) use count;

#[cfg(feature = "frontier-observer")]
use std::{cell::RefCell, collections::BTreeMap};

#[cfg(feature = "frontier-observer")]
thread_local! {
    static COUNTS: RefCell<Option<BTreeMap<&'static str, usize>>> = const { RefCell::new(None) };
}

#[cfg(feature = "frontier-observer")]
pub(crate) fn add(name: &'static str, amount: usize) {
    COUNTS.with_borrow_mut(|state| {
        if let Some(counts) = state {
            *counts.entry(name).or_default() += amount;
        }
    });
}

/// Count work on this thread for exactly one measurement. This diagnostic is
/// not metering and must not be used to authorize any operation.
#[cfg(feature = "frontier-observer")]
pub fn observe<T>(measure: impl FnOnce() -> T) -> (T, BTreeMap<&'static str, usize>) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            COUNTS.with_borrow_mut(|state| *state = None);
        }
    }
    COUNTS.with_borrow_mut(|state| {
        assert!(state.is_none(), "frontier observations cannot be nested");
        *state = Some(BTreeMap::new());
    });
    let _reset = Reset;
    let result = measure();
    (
        result,
        COUNTS.with_borrow_mut(|state| state.take().unwrap()),
    )
}
