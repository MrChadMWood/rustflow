# Installed SQLite runner loss after renewal

`tests/installed/ordinary_renewal.py --runner-loss` exercises one handoff in the
[portable microbatch requirement](../architecture/initial-release.md#portable-microbatch-processing-and-reproducible-failure-testing-2-december-2026):
loss of an ordinary runner **after renewal but before acceptance**. The default
renewal cases keep the runner alive through a scalar body, an object encoder, or
the task cutoff. The installed `ordinary_resume.py` and the R32-I
`ordinary_recovery.py` binding kill a runner **after explicit cancellation**;
the latter separately covers recovery into a fresh incarnation. Neither that
binding nor the R32-P06 waiting-retry binding exercises this live renewed
dispatch. This fixture is a focused check, not a change to either binding.
It supplies an installed variable-duration case for the R32-A adjustment;
R32-P02 calls separately for a native race exercising rejection of a delivered
old-fence completion.

Use Linux x86-64 with pidfds, `/proc`, a matching stock CPython and an existing
wheel outside the checkout. Run from the source root:

```sh
scratch=$(mktemp -d "${TMPDIR:-/tmp}"/rf-renew-loss.XXXXXX)
TMPDIR="$scratch" python3.14 -B tests/installed/ordinary_renewal.py \
  /absolute/path/to/verified-cp314-wheel.whl --runner-loss
```

The fixture installs offline into a fresh venv and owns its DAG, SQLite file and
markers. Allow about a minute of wall time. It observes the real initial
35-second lease and waits past it with the body still at its file barrier.
A read-only SQL snapshot must show the same epoch-1 attempt, deployment and
worker, still in `dispatch`, with the renewed deadline capped at the original
absolute task cutoff. The ordinary resume helper verifies and kills only the
venv's native coordinator by pidfd, waits for the wrapper to report the kill,
then releases the live body. The fixture records the late return path inside the
renewed window, observes its owned Python worker exit, and uses only that pinned
worker identity for fallback cleanup. It does not cancel the invocation, edit
SQLite, change a production clock or add a runtime hook.

After the late return marker, there must still be no producer receipt or
dependent attempt. Passive `inspect` leaves the live dispatch unchanged.
Exact-source `resume` starts before the original cutoff, consumes the previously
accepted `False` on an independent branch, and settles the original producer
attempt as held at expiry. The dependent stays blocked without a claim. SQL
and append-only task markers check that there was no repeat, that the original
cutoff and seed receipt were preserved, and that the independent result `42`
and the hold survive further inspection and resume.

This tests a body reaching its return path after its coordinator dies; it is
not a stale completion RPC delivered to a live coordinator. It does not prove
external effects stopped or may be retried. It does not qualify protected work,
object publication at the crash boundary, PostgreSQL, restore, multi-host
failover or power loss.
