//! Test-only child access to existing private budget/transaction seams.
use super::*;
use serde_json::json;

fn profile() -> OperationalProfile {
    flow_model::profile::parse(
        include_bytes!("../../../profiles/candidates/builder-linux.json"),
        true,
    )
    .unwrap()
}

fn row() -> Value {
    json!({"key":"a","inputs":{}})
}

fn size() -> usize {
    // Independent fixed grammar oracle, not the new accessor.
    1 + br#"{"inputs":{},"key":"a"}"#.len()
}

#[test]
fn foundation_exact_short_zero_byte_and_row_bounds_are_committed_only() {
    for bound in ["map", "staging", "page", "rows"] {
        for delta in [0, 1, usize::MAX] {
            let mut draft = KeyedRowsDraft::new(&profile(), &[]).unwrap();
            let exact = if bound == "rows" { 1 } else { size() };
            let limit = if delta == usize::MAX {
                0
            } else {
                exact - delta
            };
            match bound {
                "map" => draft.max_map_bytes = limit,
                "staging" => draft.max_bytes = limit,
                "page" => draft.page_bytes = limit,
                _ => draft.max_rows = limit,
            }
            let result = draft.append_page(&[row()]);
            if delta == 0 {
                result.unwrap();
                let valid = draft.finish().unwrap();
                assert_eq!(valid.canonical_row_bytes(), size());
            } else {
                assert_eq!(result, Err(Error("RESOURCE_LIMIT")), "{bound}/{limit}");
                assert_eq!(draft.rows, 0);
                assert_eq!(draft.bytes, 0);
                assert_eq!(
                    draft
                        .connection
                        .query_row("SELECT count(*) FROM keyed_rows", [], |r| r
                            .get::<_, i64>(0))
                        .unwrap(),
                    0
                );
                assert_eq!(draft.finish().err(), Some(Error("INVALID_EXPANSION_DRAFT")));
            }
        }
    }
}

#[test]
fn foundation_failed_second_page_keeps_committed_bytes_and_sql_prefix_atomic() {
    let mut draft = KeyedRowsDraft::new(&profile(), &[]).unwrap();
    draft.append_page(&[row()]).unwrap();
    let committed = size();
    assert_eq!(draft.bytes, committed);
    let page = [json!({"key":"second","inputs":{}}), row()];
    assert_eq!(
        draft.append_page(&page),
        Err(Error("DUPLICATE_EXPANSION_KEY"))
    );
    assert_eq!(draft.rows, 1);
    assert_eq!(draft.bytes, committed);
    assert_eq!(
        draft
            .connection
            .query_row("SELECT count(*) FROM keyed_rows", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(draft.finish().err(), Some(Error("INVALID_EXPANSION_DRAFT")));
}

#[test]
fn foundation_zero_work_and_latched_deadline_refuse_total_mint_without_sleep() {
    for deadline in [false, true] {
        let mut draft = KeyedRowsDraft::new(&profile(), &[]).unwrap();
        draft.append_page(&[row()]).unwrap();
        if deadline {
            // Existing private Budget seam: a deadline already reached, not a
            // timing race or altered production/profile duration.
            draft.budget = Arc::new(Budget {
                left: AtomicUsize::new(100),
                deadline: crate::deadline_clock::now(),
                transaction_control: AtomicBool::new(false),
                inherited: None,
            });
        } else {
            draft.budget.left.store(0, Ordering::Relaxed);
        }
        assert_eq!(draft.finish().err(), Some(Error("RESOURCE_LIMIT")));
    }
}

#[test]
fn foundation_inherited_meter_failure_is_charged_and_never_refunded() {
    let charged = Arc::new(AtomicUsize::new(0));
    let meter_count = Arc::clone(&charged);
    let meter: SharedMeter = Arc::new(move |n| {
        meter_count.fetch_add(n, Ordering::Relaxed);
        Ok(())
    });
    let mut draft = KeyedRowsDraft::new_internal(&profile(), &[], Some(meter)).unwrap();
    draft.append_page(&[row()]).unwrap();
    let before = charged.load(Ordering::Relaxed);
    assert_eq!(
        draft.append_page(&[row()]),
        Err(Error("DUPLICATE_EXPANSION_KEY"))
    );
    let after = charged.load(Ordering::Relaxed);
    assert!(after > before);
    assert_eq!(draft.finish().err(), Some(Error("INVALID_EXPANSION_DRAFT")));
    assert_eq!(charged.load(Ordering::Relaxed), after);
}

#[test]
fn foundation_exact_one_short_and_zero_work_cover_append_and_finish() {
    let mut measure = KeyedRowsDraft::new(&profile(), &[]).unwrap();
    let before = measure.budget.left.load(Ordering::Relaxed);
    measure.append_page(&[row()]).unwrap();
    let measured = measure.finish().unwrap();
    let needed = before - measured.draft.budget.left.load(Ordering::Relaxed);
    assert!(needed > 1);
    for allowance in [needed, needed - 1, 0] {
        let mut draft = KeyedRowsDraft::new(&profile(), &[]).unwrap();
        draft.budget.left.store(allowance, Ordering::Relaxed);
        let appended = draft.append_page(&[row()]);
        if allowance == needed {
            appended.unwrap();
            let valid = draft.finish().unwrap();
            assert_eq!(valid.canonical_row_bytes(), size());
            assert_eq!(valid.draft.budget.left.load(Ordering::Relaxed), 0);
        } else if appended.is_ok() {
            assert_eq!(draft.finish().err(), Some(Error("RESOURCE_LIMIT")));
        } else {
            assert_eq!(appended, Err(Error("RESOURCE_LIMIT")));
            assert_eq!(draft.finish().err(), Some(Error("INVALID_EXPANSION_DRAFT")));
        }
    }
}
