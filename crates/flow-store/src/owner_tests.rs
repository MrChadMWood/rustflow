use super::*;
use crate::advisory_lock::tests::{
    RELEASE_CYCLES, beside_spawning_children, hold_until_released, refused_reacquires,
    with_other_process_holder,
};
use crate::test_scratch::Scratch;

fn workspace(scratch: &Scratch) -> std::path::PathBuf {
    let path = scratch.path().join("workspace");
    let root = Root::open(&path, true).unwrap();
    drop(Owner::acquire(&root, true).unwrap());
    drop(ContentGuard::shared(&root, true).unwrap());
    path
}

/// A dropped owner or content guard is released even while a child spawned
/// by another thread still holds a copy of its descriptor before `exec`.
#[test]
fn owner_and_content_guard_reacquire_beside_spawning_children() {
    let scratch = Scratch::new("owner-release");
    let root = Root::open(&workspace(&scratch), false).unwrap();
    let owner = refused_reacquires(|| Owner::acquire(&root, false));
    let exclusive = refused_reacquires(|| ContentGuard::exclusive(&root));
    let shared_then_exclusive = refused_reacquires(|| {
        drop(ContentGuard::shared(&root, false)?);
        ContentGuard::exclusive(&root)
    });
    assert_eq!(
        (owner, exclusive, shared_then_exclusive),
        (0, 0, 0),
        "refused of {RELEASE_CYCLES} uncontended cycles each"
    );
}

#[test]
fn held_owner_still_refuses_this_process_beside_spawning_children() {
    let scratch = Scratch::new("owner-held");
    let root = Root::open(&workspace(&scratch), false).unwrap();
    beside_spawning_children(|| {
        for _ in 0..RELEASE_CYCLES / 10 {
            let owner = Owner::acquire(&root, false).unwrap();
            let shared = ContentGuard::shared(&root, false).unwrap();
            assert_eq!(
                Owner::acquire(&root, false).err(),
                Some(Error("WORKSPACE_BUSY"))
            );
            assert_eq!(ContentGuard::exclusive(&root).err(), Some(Error("GC_BUSY")));
            drop((owner, shared));
            let exclusive = ContentGuard::exclusive(&root).unwrap();
            assert_eq!(
                ContentGuard::shared(&root, false).err(),
                Some(Error("WORKSPACE_BUSY"))
            );
            drop(exclusive);
        }
    });
}

#[test]
fn other_process_owner_is_still_refused() {
    let scratch = Scratch::new("owner-process");
    let path = workspace(&scratch);
    with_other_process_holder(
        "owner::tests::owner_holder_child",
        &[("RF_OWNER_LOCK_ROOT", path.as_os_str())],
        || {
            let root = Root::open(&path, false).unwrap();
            assert_eq!(
                Owner::acquire(&root, false).err(),
                Some(Error("WORKSPACE_BUSY"))
            );
            assert_eq!(
                ContentGuard::shared(&root, false).err(),
                Some(Error("WORKSPACE_BUSY"))
            );
            assert_eq!(ContentGuard::exclusive(&root).err(), Some(Error("GC_BUSY")));
        },
    );
    let root = Root::open(&path, false).unwrap();
    drop(Owner::acquire(&root, false).unwrap());
    drop(ContentGuard::exclusive(&root).unwrap());
}

#[test]
fn owner_holder_child() {
    let Some(path) = std::env::var_os("RF_OWNER_LOCK_ROOT") else {
        return;
    };
    let root = Root::open(std::path::Path::new(&path), false).unwrap();
    let _owner = Owner::acquire(&root, false).unwrap();
    let _guard = ContentGuard::exclusive(&root).unwrap();
    hold_until_released();
}
