use super::*;
use crate::test_scratch::Scratch;
use std::{
    ffi::OsStr,
    io::{BufRead, BufReader, Read, Write},
    path::Path,
    process::{Command, Stdio},
    sync::{
        Barrier,
        atomic::{AtomicBool, Ordering},
    },
};

/// Release and reacquire cycles per regression case. Without an explicit
/// release roughly a third of the cycles are refused beside four spawning
/// threads (measured), so a correct release is the only way to pass all.
pub(crate) const RELEASE_CYCLES: usize = 2000;
const SPAWNERS: usize = 4;
const HOLDER_READY: &str = "ADVISORY_LOCK_HOLDER_READY";

/// Run `body` while other threads of this process keep spawning children,
/// so a descriptor table copy is pending in a child most of the time.
pub(crate) fn beside_spawning_children<T>(body: impl FnOnce() -> T) -> T {
    let stop = AtomicBool::new(false);
    let started = Barrier::new(SPAWNERS + 1);
    std::thread::scope(|scope| {
        for _ in 0..SPAWNERS {
            scope.spawn(|| {
                started.wait();
                while !stop.load(Ordering::Relaxed) {
                    assert!(Command::new("/bin/true").status().unwrap().success());
                }
            });
        }
        started.wait();
        // Stop the spawners even when `body` panics, or the scope never ends.
        struct Stop<'a>(&'a AtomicBool);
        impl Drop for Stop<'_> {
            fn drop(&mut self) {
                self.0.store(true, Ordering::Relaxed);
            }
        }
        let _stop = Stop(&stop);
        body()
    })
}

/// Count refused cycles of `acquire` and drop; each must be uncontended.
pub(crate) fn refused_reacquires<T, E>(mut acquire: impl FnMut() -> Result<T, E>) -> usize {
    beside_spawning_children(|| {
        (0..RELEASE_CYCLES)
            .filter(|_| acquire().map(drop).is_err())
            .count()
    })
}

/// Run the exact test `child` of this binary as another process with `env`,
/// call `check` once it reports that it holds its locks, then release it.
pub(crate) fn with_other_process_holder(child: &str, env: &[(&str, &OsStr)], check: impl FnOnce()) {
    let mut command = Command::new(std::env::current_exe().unwrap());
    command
        .args(["--exact", child, "--nocapture", "--test-threads=1"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit());
    for (key, value) in env {
        command.env(key, value);
    }
    let mut process = command.spawn().unwrap();
    let mut stdout = BufReader::new(process.stdout.take().unwrap());
    loop {
        let mut line = String::new();
        assert_ne!(stdout.read_line(&mut line).unwrap(), 0, "holder exited");
        if line.trim() == HOLDER_READY {
            break;
        }
    }
    check();
    drop(process.stdin.take());
    std::io::copy(&mut stdout, &mut std::io::sink()).unwrap();
    assert!(process.wait().unwrap().success());
}

/// Child side of [`with_other_process_holder`]: report, then keep every lock
/// the caller holds until the parent closes stdin.
pub(crate) fn hold_until_released() {
    let mut out = std::io::stdout().lock();
    writeln!(out, "\n{HOLDER_READY}").unwrap();
    out.flush().unwrap();
    drop(out);
    std::io::stdin().read_to_end(&mut Vec::new()).unwrap();
}

fn open(path: &Path) -> File {
    // std opens with O_CLOEXEC, as every product lock file is.
    File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .unwrap()
}

#[test]
fn released_lock_reacquires_beside_spawning_children() {
    let scratch = Scratch::new("advisory-release");
    let path = scratch.path().join("lock");
    let exclusive = refused_reacquires(|| Locked::exclusive(open(&path)));
    let shared_then_exclusive = refused_reacquires(|| {
        drop(Locked::shared(open(&path))?);
        Locked::exclusive(open(&path))
    });
    let borrowed = refused_reacquires(|| {
        let file = open(&path);
        Locked::exclusive(&file).map(drop)
    });
    assert_eq!(
        (exclusive, shared_then_exclusive, borrowed),
        (0, 0, 0),
        "refused of {RELEASE_CYCLES} uncontended cycles each"
    );
}

#[test]
fn held_lock_refuses_other_descriptions_beside_spawning_children() {
    let scratch = Scratch::new("advisory-held");
    let path = scratch.path().join("lock");
    beside_spawning_children(|| {
        for _ in 0..RELEASE_CYCLES / 10 {
            let held = Locked::exclusive(open(&path)).unwrap();
            assert!(matches!(
                Locked::exclusive(open(&path)),
                Err(TryLockError::WouldBlock)
            ));
            assert!(matches!(
                Locked::shared(open(&path)),
                Err(TryLockError::WouldBlock)
            ));
            drop(held);
            let shared = Locked::shared(open(&path)).unwrap();
            let second = Locked::shared(open(&path)).unwrap();
            assert!(matches!(
                Locked::exclusive(open(&path)),
                Err(TryLockError::WouldBlock)
            ));
            drop((shared, second));
        }
    });
}

#[test]
fn other_process_holder_is_still_refused() {
    let scratch = Scratch::new("advisory-process");
    let path = scratch.path().join("lock");
    drop(open(&path));
    for mode in ["exclusive", "shared"] {
        with_other_process_holder(
            "advisory_lock::tests::advisory_lock_holder_child",
            &[
                ("RF_ADVISORY_LOCK_PATH", path.as_os_str()),
                ("RF_ADVISORY_LOCK_MODE", OsStr::new(mode)),
            ],
            || {
                assert!(matches!(
                    Locked::exclusive(open(&path)),
                    Err(TryLockError::WouldBlock)
                ));
                let shared = Locked::shared(open(&path));
                assert_eq!(shared.is_ok(), mode == "shared");
            },
        );
        // The holder's exit released it; nothing in this process holds it.
        drop(Locked::exclusive(open(&path)).unwrap());
    }
}

#[test]
fn advisory_lock_holder_child() {
    let (Some(path), Some(mode)) = (
        std::env::var_os("RF_ADVISORY_LOCK_PATH"),
        std::env::var_os("RF_ADVISORY_LOCK_MODE"),
    ) else {
        return;
    };
    let file = open(Path::new(&path));
    let _held = match mode.to_str() {
        Some("exclusive") => Locked::exclusive(file),
        Some("shared") => Locked::shared(file),
        other => panic!("unknown holder mode {other:?}"),
    }
    .unwrap();
    hold_until_released();
}
