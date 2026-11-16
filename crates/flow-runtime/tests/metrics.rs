use flow_runtime::metrics::{Metric, OperationCounters};

#[test]
fn overflow_is_visible_sticky_and_never_wraps() {
    let mut counters = OperationCounters::new(4096).unwrap();
    counters.add(Metric::Dispatches, u64::MAX).unwrap();
    assert_eq!(
        counters.add(Metric::Dispatches, 1).unwrap_err().0,
        "RESOURCE_LIMIT"
    );
    assert_eq!(counters.value(Metric::Dispatches), u64::MAX);
    assert!(counters.failed());
    assert_eq!(
        counters.record_essential(1).unwrap_err().0,
        "RESOURCE_LIMIT"
    );
    assert_eq!(counters.value(Metric::EssentialRecords), 0);
}

#[test]
fn essential_byte_admission_is_atomic_and_cannot_be_disabled() {
    assert!(OperationCounters::new(0).is_err());
    let mut counters = OperationCounters::new(8).unwrap();
    counters.record_essential(8).unwrap();
    assert_eq!(
        counters.record_essential(1).unwrap_err().0,
        "RESOURCE_LIMIT"
    );
    assert_eq!(counters.value(Metric::EssentialBytes), 8);
    assert_eq!(counters.value(Metric::EssentialRecords), 1);
    assert!(counters.failed());
}

#[test]
fn essential_totals_cannot_bypass_record_admission() {
    let mut counters = OperationCounters::new(8).unwrap();
    assert!(counters.add(Metric::EssentialRecords, 1).is_err());
    assert_eq!(counters.value(Metric::EssentialRecords), 0);
    assert!(counters.add(Metric::EssentialBytes, 1).is_err());
    assert_eq!(counters.value(Metric::EssentialBytes), 0);
}

#[test]
fn repeated_accounting_has_fixed_storage_and_exact_totals() {
    let mut counters = OperationCounters::new(1_000_000).unwrap();
    let before = std::mem::size_of_val(&counters);
    for _ in 0..10_000 {
        counters.add(Metric::Dispatches, 1).unwrap();
        counters.record_essential(3).unwrap();
    }
    assert_eq!(std::mem::size_of_val(&counters), before);
    assert!(before <= 128);
    assert_eq!(counters.value(Metric::Dispatches), 10_000);
    assert_eq!(counters.value(Metric::EssentialBytes), 30_000);
    assert_eq!(counters.value(Metric::EssentialRecords), 10_000);
}
