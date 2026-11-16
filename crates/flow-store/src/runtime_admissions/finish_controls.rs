//! One opt-in test observation, not a cache, budget or native proof carrier.
//! Matching a segment affects counters only; production contains no probe.
use super::*;
use std::cell::RefCell;

struct Observation {
    segment: String,
    owned: usize,
    raw: usize,
}

thread_local! {
    static OBSERVATION: RefCell<Option<Observation>> = const { RefCell::new(None) };
}

pub(super) fn note(binding: &Binding, raw: bool) {
    OBSERVATION.with(|cell| {
        if let Some(observation) = cell.borrow_mut().as_mut()
            && observation.segment == binding.segment_id
        {
            if raw {
                observation.raw += 1;
            } else {
                observation.owned += 1;
            }
        }
    });
}

#[test]
#[ignore = "requires a fresh owned native writer fixture; no execution or memory qualification"]
fn native_mapped_completion_uses_raw_direct_finish_and_preserves_exact_receipt() {
    let path = std::env::var("LAUNCH_CONTROL_FIXTURE").unwrap();
    let p = flow_model::profile::parse(
        &std::fs::read(std::env::var("LAUNCH_CONTROL_PROFILE").unwrap()).unwrap(),
        true,
    )
    .unwrap();
    let snapshot = Snapshot::open(Path::new(&path), &p).unwrap();
    let c = &snapshot.connection;
    // Select actual completed generated history, not a manufactured candidate.
    // Row decoding below is an independent expected output, never native proof.
    let (command, workflow, admission, completion): (String, String, Vec<u8>, Vec<u8>) = c.query_row(
        "SELECT a.command_id,t.workflow_id,a.body,c.body FROM runtime_admissions a JOIN task_completions c ON c.command_id=a.command_id JOIN workflow_tasks t ON t.command_id=a.command_id WHERE t.task_path LIKE '%.__map_%' ORDER BY a.committed_sequence LIMIT 1",
        [], |row| Ok((row.get(0)?,row.get(1)?,row.get(2)?,row.get(3)?)),
    ).unwrap();
    let expected_admission = json::parse(&admission, p.limits).unwrap();
    assert!(
        expected_admission["context"]
            .get("expansion_membership")
            .is_some()
    );
    let expected = json::parse(&completion, p.limits).unwrap();
    let operation = snapshot.read_operation().unwrap();
    let (initial, scope) =
        expansion_publication::load_workflow_context(c, &p, &snapshot._root, &workflow).unwrap();
    let profile = read_operation::cohort_context(c)
        .unwrap()
        .unwrap()
        .profile_owner(c)
        .unwrap();
    OBSERVATION.with(|cell| {
        *cell.borrow_mut() = Some(Observation {
            segment: expected_admission["binding"]["segment_id"]
                .as_str()
                .unwrap()
                .to_owned(),
            owned: 0,
            raw: 0,
        });
    });
    let result =
        task_completions::read_with_initial_inputs(c, &profile, &command, Some(&initial), None);
    let observed = OBSERVATION.with(|cell| cell.borrow_mut().take()).unwrap();
    drop(scope);
    // Preserve an earlier native error (including shared-budget latching)
    // before claiming that the representation-choice witness was attained.
    let receipt = operation.finish(c, result).unwrap().unwrap();
    assert!(
        observed.raw > 0,
        "the real direct completion consumer must select raw finish"
    );
    assert_eq!(
        observed.owned, 0,
        "no whole-admission owned finish for this direct producer"
    );
    assert_eq!(*receipt, expected);
    // Other producer/retained/recovery owners are not counted as removed. This
    // observes representation choice, not a pre-growth or allocation maximum.
}
