//! The standard observation CLI journey supplies the fixture and controls the
//! concurrent writer; this child keeps one real native Snapshot open.
use flow_store::Snapshot;
use std::{
    io::{Read, Write},
    path::Path,
};

#[test]
#[ignore = "controlled by tools.tests.test_standard_observation_journey"]
fn hold_pinned_lineage_snapshot() {
    let profile = flow_model::profile::parse(
        &std::fs::read(std::env::var_os("LINEAGE_TEST_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let root = std::env::var_os("LINEAGE_TEST_WORKSPACE").unwrap();
    let catalog = std::env::var("LINEAGE_TEST_CATALOG").unwrap();
    let source = std::env::var("LINEAGE_TEST_SOURCE").unwrap();
    let snapshot = Snapshot::open(Path::new(&root), &profile).unwrap();
    let before = snapshot
        .indexed_lineage_snapshot(&catalog, &source)
        .unwrap();
    println!("LINEAGE_READY {before}");
    std::io::stdout().flush().unwrap();
    std::io::stdin().read_exact(&mut [0]).unwrap();
    assert_eq!(
        snapshot
            .indexed_lineage_snapshot(&catalog, &source)
            .unwrap(),
        before
    );
}
