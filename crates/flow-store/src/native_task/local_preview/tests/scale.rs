//! Ordinary plans far beyond the specialized-route size: submission, paged
//! readiness, dispatch, inspection and resume verification stay bounded per
//! operation. Readiness polls hold at most one page of candidates.

use super::*;
use std::time::{Duration, Instant};

/// A root, a fan-out, a reverse-named chain behind the fan in key order, and
/// fan-in joins at the per-task predecessor bound.
pub(super) fn large_plan(total: usize) -> Vec<(String, Vec<String>)> {
    let chain = total / 5;
    let joins = 8;
    let fan = total - 1 - chain - joins;
    let mut tasks = vec![("r".to_string(), vec![])];
    let mut fan_names = Vec::with_capacity(fan);
    for i in 0..fan {
        let name = format!("f{i:06}");
        fan_names.push(name.clone());
        tasks.push((name, vec!["r".to_string()]));
    }
    // Chain c{chain-1} <- ... <- c000000: each successor sorts before its
    // predecessor, so a naive restart-from-the-first-key sweep is quadratic.
    let mut previous = "r".to_string();
    for i in (0..chain).rev() {
        let name = format!("c{i:06}");
        tasks.push((name.clone(), vec![previous]));
        previous = name;
    }
    for j in 0..joins {
        let mut predecessors: Vec<String> = fan_names
            .iter()
            .skip(j * flow_model::native_task::MAX_PREDECESSORS)
            .take(flow_model::native_task::MAX_PREDECESSORS - 1)
            .cloned()
            .collect();
        predecessors.push(previous.clone());
        predecessors.sort();
        tasks.push((format!("j{j:02}"), predecessors));
    }
    assert_eq!(tasks.len(), total);
    tasks
}

fn invocations(plan: &[(String, Vec<String>)], label: &str) -> Vec<Invocation> {
    let revision = blob_digest(label.as_bytes());
    let inputs = bindings(plan);
    plan.iter()
        .map(|(name, _)| Invocation {
            id: InvocationId {
                run: RUN.into(),
                revision: revision.clone(),
                task: name.clone(),
            },
            definition: revision.clone(),
            inputs: input_bindings_digest(&inputs[name]).unwrap(),
            output_contract: output_contract(),
            loss_policy: LossPolicy::Hold,
        })
        .collect()
}

fn bindings(plan: &[(String, Vec<String>)]) -> OrdinaryInputBindings {
    plan.iter()
        .map(|(name, predecessors)| {
            let map = predecessors
                .iter()
                .enumerate()
                .map(|(i, p)| (format!("p{i}"), p.clone()))
                .collect();
            (name.clone(), map)
        })
        .collect()
}

#[test]
fn thousand_task_plan_runs_with_paged_readiness_and_bounded_polls() {
    run_scale(1_000, Duration::from_secs(600));
}

/// The documented default limit. Run optimized:
/// `cargo test --release -p flow-store --lib -- --ignored ten_thousand_task`.
#[test]
#[ignore = "10,000-task scale lane; run with --release"]
fn ten_thousand_task_plan_runs_with_paged_readiness_and_bounded_polls() {
    run_scale(10_000, Duration::from_secs(1_800));
}

fn run_scale(total: usize, bound: Duration) {
    let scratch = Scratch::new("preview-scale");
    let path = scratch.path().join("tasks.db");
    let mut store = SqliteTaskStore::initialize(&path, NAMESPACE).unwrap();
    let plan = large_plan(total);
    let invocations = invocations(&plan, "scale");
    let submissions: Vec<_> = invocations
        .iter()
        .zip(&plan)
        .map(|(invocation, (_, predecessors))| PreviewSubmission {
            invocation,
            predecessors,
            retry: None,
        })
        .collect();
    let inputs = bindings(&plan);
    let started = Instant::now();
    store
        .submit_local_preview_rules(
            &submissions,
            None,
            &Default::default(),
            &Default::default(),
            Some(&inputs),
        )
        .unwrap();
    let submit = started.elapsed();
    let worker = store.register_worker("worker").unwrap();

    // The runner's policy: re-read the page that produced the last attempt,
    // advance the cursor over pages without ready work, and start a new sweep
    // from the first key only after a sweep ends.
    let started = Instant::now();
    let (mut start, mut done, mut polls, mut largest, mut sweeps) = (None, 0, 0, 0, 0);
    let mut ran_this_sweep = false;
    while done < total {
        let page = store.ready(start.as_ref(), READY_PAGE).unwrap();
        polls += 1;
        largest = largest.max(page.scanned as usize);
        assert!(page.scanned <= READY_PAGE && page.ready.len() <= READY_PAGE as usize);
        if let Some(id) = page.ready.first() {
            let claim = store.claim(id, &worker, MAX_LEASE_MS).unwrap().unwrap();
            let (completion, bundle) = success(claim.fence);
            store.complete_bundle(&completion, &bundle).unwrap();
            done += 1;
            ran_this_sweep = true;
            continue;
        }
        start = page.next;
        if start.is_none() {
            sweeps += 1;
            assert!(
                ran_this_sweep,
                "a sweep found no ready work before the plan finished"
            );
            ran_this_sweep = false;
        }
    }
    let run = started.elapsed();
    assert!(!store.local_preview_has_work().unwrap());
    assert_eq!(largest, READY_PAGE as usize);

    let started = Instant::now();
    let snapshot = store.local_preview_snapshot().unwrap();
    let inspect = started.elapsed();
    assert_eq!(snapshot.len(), total);
    assert!(
        snapshot
            .iter()
            .all(|task| matches!(task.state, TaskState::Succeeded { .. }))
    );
    let started = Instant::now();
    store
        .verify_local_preview_rules(
            &submissions,
            &Default::default(),
            &Default::default(),
            Some(&inputs),
        )
        .unwrap();
    let verify = started.elapsed();
    eprintln!(
        "scale sqlite: tasks={total} submit={submit:?} run={run:?} polls={polls} sweeps={sweeps} \
         inspect={inspect:?} verify={verify:?}"
    );
    // Generous bounds: linear work, never quadratic sweeps.
    assert!(submit + run + inspect + verify < bound);
    assert!(polls < 4 * total, "polls {polls} show a quadratic sweep");
}
