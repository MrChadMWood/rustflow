//! R32-P01 at the real SQLite claim boundary: two workers claim one task.
//!
//! Each worker uses its own independently opened connection and registration.
//! Both read the same queued invocation as ready before either claim commits.
//! Claims use `BEGIN IMMEDIATE`, so the SQLite writer lock is the linearization
//! point. The fixture pauses the winner's real claim at its commit, while it
//! still holds the writer lock, and releases it only after the competing claim
//! has reported `SQLITE_BUSY` to its busy handler. The loser then re-reads the
//! committed state inside its own transaction and admits nothing.

use super::*;
use std::{
    cell::RefCell,
    sync::mpsc::{self, Receiver, Sender},
    thread,
};

const RACE_TIMEOUT: Duration = Duration::from_secs(10);

struct Contention {
    blocked: Sender<()>,
    committed: Receiver<()>,
}

thread_local! {
    static CONTENTION: RefCell<Option<Contention>> = const { RefCell::new(None) };
}

/// Busy handler for the losing connection: report the first real
/// `SQLITE_BUSY`, then retry once only after the winner's claim returned.
fn wait_for_winner(_: i32) -> bool {
    CONTENTION.with(|state| {
        state.borrow_mut().take().is_some_and(|race| {
            race.blocked.send(()).is_ok() && race.committed.recv_timeout(RACE_TIMEOUT).is_ok()
        })
    })
}

fn race(
    winner: &mut SqliteTaskStore,
    winner_worker: &str,
    loser: &mut SqliteTaskStore,
    loser_worker: &str,
    task: &InvocationId,
) -> (Option<Admission>, Option<Admission>) {
    let (in_commit, winner_in_commit) = mpsc::channel();
    let (blocked, loser_is_blocked) = mpsc::channel();
    let (winner_returned, committed) = mpsc::channel();
    winner
        .conn
        .commit_hook(Some(move || {
            // Returning true would roll the claim back; only a broken fixture does.
            in_commit.send(()).is_err() || loser_is_blocked.recv_timeout(RACE_TIMEOUT).is_err()
        }))
        .unwrap();
    let result = thread::scope(|scope| {
        let claim = scope.spawn(|| {
            let result = winner.claim(task, winner_worker, 60_000);
            let _ = winner_returned.send(());
            result
        });
        winner_in_commit.recv_timeout(RACE_TIMEOUT).unwrap();
        CONTENTION.with(|state| state.replace(Some(Contention { blocked, committed })));
        loser.conn.busy_handler(Some(wait_for_winner)).unwrap();
        let lost = loser.claim(task, loser_worker, 60_000);
        (claim.join().unwrap().unwrap(), lost.unwrap())
    });
    winner.conn.commit_hook(None::<fn() -> bool>).unwrap();
    loser.conn.busy_timeout(Duration::from_secs(5)).unwrap();
    // The loser really waited on the winner's writer lock.
    assert!(CONTENTION.with(|state| state.borrow().is_none()));
    result
}

fn attempts(store: &SqliteTaskStore, task: &str) -> Vec<(i64, String, String)> {
    let mut stmt = store
        .conn
        .prepare("SELECT epoch, worker, state FROM attempt WHERE task = ?1 ORDER BY epoch")
        .unwrap();
    stmt.query_map([task], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap()
}

/// R32-P01: one claim wins; the loser refreshes and continues with other work.
#[test]
fn concurrent_claims_of_one_invocation_have_one_winner_and_the_loser_refreshes() {
    for first_wins in [true, false] {
        let scratch = Scratch::new("native-claim-race");
        let path = scratch.path().join("tasks.db");
        let mut setup = SqliteTaskStore::initialize(&path, "deployment").unwrap();
        let contended = submit(&mut setup, "contended", LossPolicy::Hold);
        let independent = submit(&mut setup, "independent", LossPolicy::Hold);
        drop(setup);

        let mut first = SqliteTaskStore::open(&path).unwrap();
        let mut second = SqliteTaskStore::open(&path).unwrap();
        let first_worker = first.register_worker("first").unwrap();
        let second_worker = second.register_worker("second").unwrap();
        assert_ne!(first_worker, second_worker);
        // Both workers decide from their own snapshot that the task is ready.
        for store in [&first, &second] {
            let page = store.ready(None, MAX_DISCOVERY_PAGE).unwrap();
            assert_eq!(page.ready, [contended.id.clone(), independent.id.clone()]);
        }

        let (winner, winner_worker, loser, loser_worker) = if first_wins {
            (&mut first, &first_worker, &mut second, &second_worker)
        } else {
            (&mut second, &second_worker, &mut first, &first_worker)
        };
        let (won, lost) = race(winner, winner_worker, loser, loser_worker, &contended.id);
        let won = won.expect("the paused claim commits its admission");
        assert!(
            lost.is_none(),
            "the waiting claim must not admit a second attempt"
        );
        assert_eq!(won.invocation, contended);
        assert_eq!(won.fence.epoch, 1);
        assert_eq!(&won.fence.worker_incarnation, winner_worker);
        assert_eq!(
            attempts(loser, "contended"),
            [(1, winner_worker.clone(), "dispatch".into())]
        );

        // The loser refreshes: the claimed task is no longer offered, a repeat
        // claim still admits nothing, and unrelated work remains claimable.
        assert_eq!(
            loser.ready(None, MAX_DISCOVERY_PAGE).unwrap().ready,
            std::slice::from_ref(&independent.id)
        );
        assert!(
            loser
                .claim(&contended.id, loser_worker, 60_000)
                .unwrap()
                .is_none()
        );
        let other = loser
            .claim(&independent.id, loser_worker, 60_000)
            .unwrap()
            .unwrap();
        assert_eq!(other.fence.epoch, 1);
        loser.complete(&completion(other, "independent")).unwrap();
        let accepted = completion(won, "contended");
        assert_eq!(winner.complete(&accepted).unwrap().completion, accepted);
        assert_eq!(
            loser.lookup("contended").unwrap().unwrap().completion,
            accepted
        );
        assert_eq!(
            attempts(loser, "contended"),
            [(1, winner_worker.clone(), "accepted".into())]
        );
        assert!(
            loser
                .ready(None, MAX_DISCOVERY_PAGE)
                .unwrap()
                .ready
                .is_empty()
        );
    }
}
