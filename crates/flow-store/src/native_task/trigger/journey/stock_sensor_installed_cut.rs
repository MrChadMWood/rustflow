//! R32-P09 and R32-P12 through the wheel-installed `flow-local sensor`
//! commands: repeated competing evaluations of one cursor revision, and
//! planning only from the exact catalog cut accepted for a request.

use super::*;
use crate::native_task::trigger::catalog::read_cut;
use flow_model::native_trigger::TriggerRequest;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};

const ROUNDS: u8 = 3;

impl Installed {
    fn dispatch(&self, name: &str, key: &str, target: &Path) -> Output {
        let profile = json_file(
            self.scratch.path(),
            name,
            json!({
                "version":1,"database":self.db,
                "namespace":self.profile["namespace"],"incarnation":self.profile["incarnation"],
                "trigger":TRIGGER,"request":key,"target_plan":target,
                "target_task":"load","target_inputs":self.profile["target_inputs"],
            }),
        );
        Command::new(&self.flow)
            .args(["sensor", "dispatch"])
            .arg(profile)
            .arg("--python")
            .arg(&self.python)
            .output()
            .unwrap()
    }
}

fn refused(output: &Output, code: &str) {
    assert!(!output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(code),
        "expected {code}: {output:?}"
    );
}

fn reply(output: &Output) -> Value {
    accepted(output);
    serde_json::from_slice(&output.stdout).unwrap()
}

/// Wait until both held evaluators report the original revision they read.
fn both_entered(root: &Path, names: &[String; 2], revision: u8, children: &mut [Child; 2]) -> bool {
    let until = Instant::now() + Duration::from_secs(10);
    loop {
        if names.iter().all(|name| {
            fs::read_to_string(root.join(name)).ok().as_deref() == Some(&revision.to_string())
        }) {
            return true;
        }
        if Instant::now() >= until
            || children
                .iter_mut()
                .any(|child| child.try_wait().unwrap().is_some())
        {
            return false;
        }
        thread::sleep(Duration::from_millis(10));
    }
}

/// In one read snapshot every accepted intent's exact cut is projected, and
/// every planned root for a trigger run carries that request's exact cut.
fn exact_projection(view: &SqliteTaskStore) -> (usize, usize) {
    let tx = view.conn.unchecked_transaction().unwrap();
    let intents: Vec<(String, Vec<u8>)> = tx
        .prepare("SELECT request_key, payload FROM trigger_request_intent WHERE trigger_key = ?1")
        .unwrap()
        .query_map([TRIGGER], |row| Ok((row.get(0)?, row.get(1)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    let mut planned = 0;
    for (key, payload) in &intents {
        let request = TriggerRequest {
            key: key.clone(),
            payload: payload.clone(),
        };
        let pin = request.catalog_cut().unwrap().unwrap();
        assert!(
            read_cut(&tx, pin).unwrap().is_some(),
            "accepted request {key} is visible without its exact catalog cut"
        );
        let run = tx
            .query_row(
                "SELECT run_id FROM trigger_logical_run WHERE trigger_key = ?1 AND request_key = ?2",
                [TRIGGER, key.as_str()],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .unwrap();
        let Some(run) = run else { continue };
        let revisions: Vec<String> = tx
            .prepare("SELECT revision FROM invocation WHERE run = ?1")
            .unwrap()
            .query_map([&run], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert!(revisions.len() <= 1, "{run} has several roots");
        for revision in &revisions {
            assert_eq!(revision, pin, "{key} planned from a different catalog cut");
        }
        planned += revisions.len();
    }
    tx.finish().unwrap();
    (intents.len(), planned)
}

#[test]
#[ignore = "requires one exact wheel-installed flow-local and its Python"]
fn atomic_sensor_stock_installed_rounds_race() {
    let f = Installed::new();
    let root = f.scratch.path();
    let mut prior = TriggerCursor::default();
    let mut winners = Vec::new();
    for round in 0..ROUNDS {
        let tags = ["a", "b"];
        let key = format!("shared-{round}");
        let targets = [0, 1].map(|side| {
            f.target(
                &format!("r{round}-{}-target", tags[side]),
                100 * (side as i64 + 1) + i64::from(round),
            )
        });
        let entered = tags.map(|tag| format!("r{round}-{tag}.entered"));
        let profiles = [0, 1].map(|side| {
            let input = json_file(
                root,
                &format!("r{round}-{}.input", tags[side]),
                json!({
                    "barrier": entered[side], "release": format!("r{round}.release"),
                    "prior": prior.value, "next": [10 * (round + 1) + side as u8],
                    "keys": [key],
                }),
            );
            f.profile(&format!("r{round}-{}", tags[side]), &targets[side], &input)
        });
        let before = progress(&f.view());
        assert_eq!(before.cursor, prior);
        let mut children = profiles.each_ref().map(|profile| f.start(profile));
        let held = both_entered(root, &entered, round, &mut children);
        let at_barrier = progress(&f.view());
        file(root, &format!("r{round}.release"), b"");
        let replies = children.map(|child| child.wait_with_output().unwrap());
        assert!(
            held,
            "round {round}: evaluators did not both read revision {round}: {replies:?}"
        );
        assert_eq!(at_barrier, before);
        let (winner, loser) = match (replies[0].status.success(), replies[1].status.success()) {
            (true, false) => (0, 1),
            (false, true) => (1, 0),
            _ => panic!("round {round}: expected one winner: {replies:?}"),
        };
        refused(&replies[loser], "SENSOR_CURSOR_OR_FENCE_STALE");
        let response = reply(&replies[winner]);
        let pin = response["requests"][0]["catalog_cut"]
            .as_str()
            .unwrap()
            .to_owned();
        assert_eq!(
            response["requests"],
            json!([{"key": key, "catalog_cut": pin}])
        );
        let next = TriggerCursor {
            revision: i64::from(round) + 1,
            value: vec![10 * (round + 1) + winner as u8],
        };
        let after = progress(&f.view());
        let mut counts = before.counts;
        for count in &mut counts[..7] {
            *count += 1;
        }
        assert_eq!(
            after,
            Progress {
                cursor: next.clone(),
                checkpoint: before.checkpoint.clone(),
                counts,
            }
        );
        let view = f.view();
        assert_eq!(
            view.lookup_trigger_evaluation(TRIGGER, &format!("r{round}-{}", tags[loser]))
                .unwrap(),
            None
        );
        let pending: Vec<_> = view
            .pending_trigger_requests(8)
            .unwrap()
            .into_iter()
            .filter(|intent| intent.request.key == key)
            .collect();
        assert_eq!(pending.len(), 1);
        assert_eq!(
            pending[0].request.catalog_cut().unwrap(),
            Some(pin.as_str())
        );
        drop(view);
        // Retrying the loser's original occurrence cannot advance the head or
        // substitute its differing payload for the shared request key. Either
        // refusal (stale cursor or conflicting payload) leaves no trace.
        let retry = f.start(&profiles[loser]).wait_with_output().unwrap();
        assert!(!retry.status.success(), "{retry:?}");
        let stderr = String::from_utf8_lossy(&retry.stderr);
        assert!(
            stderr.contains("SENSOR_CURSOR_OR_FENCE_STALE") || stderr.contains("SENSOR_CONFLICT"),
            "{retry:?}"
        );
        assert_eq!(
            f.view()
                .lookup_trigger_evaluation(TRIGGER, &format!("r{round}-{}", tags[loser]))
                .unwrap(),
            None
        );
        assert_eq!(progress(&f.view()), after);
        winners.push((key, pin, targets, winner, loser, round));
        prior = next;
    }

    for (key, pin, targets, winner, loser, round) in &winners {
        let before = progress(&f.view());
        refused(
            &f.dispatch(&format!("crossed-{round}.json"), key, &targets[*loser]),
            "SENSOR_DISPATCH_BINDING_MISMATCH",
        );
        assert_eq!(progress(&f.view()), before);
        let report = reply(&f.dispatch(&format!("dispatch-{round}.json"), key, &targets[*winner]));
        assert_eq!(
            report["value"],
            100 * (*winner as i64 + 1) + i64::from(*round)
        );
        let invocation = &report["receipt"]["completion"]["fence"]["invocation"];
        assert_eq!(invocation["revision"], json!(pin));
        assert_eq!(
            invocation["run"],
            json!(
                f.view()
                    .lookup_trigger_run(TRIGGER, key)
                    .unwrap()
                    .unwrap()
                    .id
            )
        );
    }
    let view = f.view();
    assert!(view.pending_trigger_requests(8).unwrap().is_empty());
    assert_eq!(exact_projection(&view), (3, 3));
    let last = progress(&view);
    assert_eq!(last.cursor.revision, i64::from(ROUNDS));
    // Baseline capture plus three evaluations and three dispatched roots.
    assert_eq!(last.counts, [3, 3, 3, 3, 3, 7, 7, 3, 0]);
}

#[test]
#[ignore = "requires one exact wheel-installed flow-local and its Python"]
fn atomic_sensor_stock_installed_exact_catalog_cut() {
    let f = Installed::new();
    let root = f.scratch.path().to_owned();
    let stop = Arc::new(AtomicBool::new(false));
    let observer = {
        let (db, stop) = (f.db.clone(), stop.clone());
        thread::spawn(move || {
            let view = SqliteTaskStore::open_read_only(&db).unwrap();
            let mut samples = 0_u64;
            let mut seen = (0, 0);
            while !stop.load(Ordering::Acquire) {
                let now = exact_projection(&view);
                assert!(
                    now.0 >= seen.0 && now.1 >= seen.1,
                    "projection went backwards"
                );
                seen = now;
                samples += 1;
            }
            (samples, seen)
        })
    };
    let target_a = f.target("target-a", 11);
    let target_b = f.target("target-b", 22);

    let first = json_file(
        &root,
        "first.input",
        json!({
            "barrier":"first.entered","release":"first.release",
            "prior":[],"next":[1],"keys":["load-a"],
        }),
    );
    let mut evaluator = f.start(&f.profile("first", &target_a, &first));
    let until = Instant::now() + Duration::from_secs(10);
    while fs::read_to_string(root.join("first.entered"))
        .ok()
        .as_deref()
        != Some("0")
    {
        assert!(
            Instant::now() < until && evaluator.try_wait().unwrap().is_none(),
            "evaluator did not read the original cursor"
        );
        thread::sleep(Duration::from_millis(10));
    }
    // The evaluator has run but nothing is accepted: a dispatcher must wait
    // rather than plan a root for the request.
    let held = progress(&f.view());
    refused(
        &f.dispatch("early.json", "load-a", &target_a),
        "SENSOR_REQUEST_NOT_FOUND",
    );
    assert_eq!(progress(&f.view()), held);

    // Race repeated dispatchers with the acceptance commit: each sees either
    // no request or the request with its exact projected cut.
    file(&root, "first.release", b"");
    let until = Instant::now() + Duration::from_secs(20);
    let mut waits = 0;
    let delivered = loop {
        let output = f.dispatch(&format!("race-{waits}.json"), "load-a", &target_a);
        if output.status.success() {
            break reply(&output);
        }
        refused(&output, "SENSOR_REQUEST_NOT_FOUND");
        waits += 1;
        assert!(
            Instant::now() < until,
            "accepted request was never dispatched"
        );
    };
    let accepted_a = reply(&evaluator.wait_with_output().unwrap());
    let pin_a = accepted_a["requests"][0]["catalog_cut"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(delivered["value"], 11);
    let invocation = &delivered["receipt"]["completion"]["fence"]["invocation"];
    assert_eq!(invocation["revision"], json!(pin_a));
    let run_a = f
        .view()
        .lookup_trigger_run(TRIGGER, "load-a")
        .unwrap()
        .unwrap();
    assert_eq!(invocation["run"], json!(run_a.id));

    // A later evaluation projects a different same-task cut.
    let second = json_file(
        &root,
        "second.input",
        json!({"prior":[1],"next":[2],"keys":["load-b"]}),
    );
    let accepted_b = reply(
        &f.start(&f.profile("second", &target_b, &second))
            .wait_with_output()
            .unwrap(),
    );
    let pin_b = accepted_b["requests"][0]["catalog_cut"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(pin_a, pin_b);
    let current = progress(&f.view());
    assert_eq!(current.counts[3], 2);

    // Neither a newer evaluation nor a dispatcher can move the accepted
    // request onto the newer projected cut.
    let substitute = json_file(
        &root,
        "substitute.input",
        json!({"prior":[2],"next":[3],"keys":["load-a"]}),
    );
    refused(
        &f.start(&f.profile("substitute", &target_b, &substitute))
            .wait_with_output()
            .unwrap(),
        "SENSOR_CONFLICT",
    );
    refused(
        &f.dispatch("crossed-a.json", "load-a", &target_b),
        "SENSOR_DISPATCH_BINDING_MISMATCH",
    );
    refused(
        &f.dispatch("crossed-b.json", "load-b", &target_a),
        "SENSOR_DISPATCH_BINDING_MISMATCH",
    );
    assert_eq!(progress(&f.view()), current);
    assert_eq!(
        reply(&f.dispatch("replay-a.json", "load-a", &target_a)),
        delivered
    );
    let delivered_b = reply(&f.dispatch("dispatch-b.json", "load-b", &target_b));
    assert_eq!(delivered_b["value"], 22);
    assert_eq!(
        delivered_b["receipt"]["completion"]["fence"]["invocation"]["revision"],
        json!(pin_b)
    );

    stop.store(true, Ordering::Release);
    let (samples, seen) = observer.join().unwrap();
    assert!(
        samples > 1,
        "the projection observer took {samples} snapshots"
    );
    assert_eq!(seen, (2, 2));
    assert_eq!(exact_projection(&f.view()), (2, 2));
    eprintln!("exact catalog cut: {waits} dispatcher waits; {samples} observer snapshots");
}
