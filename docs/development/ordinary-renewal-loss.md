# Installed SQLite runner loss after renewal

`tests/installed/ordinary_renewal.py --runner-loss` exercises one handoff in the
[portable microbatch clarification](../architecture/initial-release.md#portable-microbatch-processing-and-reproducible-failure-testing-2-december-2026):
loss of an ordinary runner **after renewal but before acceptance**. The default
renewal cases keep the runner alive through a scalar body, an object encoder, or
the task cutoff. The installed `ordinary_resume.py` and the R32-I
`ordinary_recovery.py` binding kill a runner **after explicit cancellation**;
the latter separately covers recovery into a fresh incarnation. Neither that
binding nor the R32-P06 waiting-retry binding exercises this live renewed
dispatch. This fixture is a focused R32-M2-02 check, not a change to either binding.
It supplies an installed variable-duration case for the R32-A adjustment;
R32-P02 calls separately for a native race exercising rejection of a delivered
old-fence completion.

Use Linux x86-64 with pidfds, `/proc`, a matching stock CPython and an existing
wheel outside the checkout. Run from the assigned source root:

```sh
scratch=$(mktemp -d /tmp/opencode/rf-renew-loss.XXXXXX)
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

## Fixture-development artifact

- Wheel source: qualified `41d6baa843cc3c7eeea44d9bfb38057193f5149a`. Consumed
  the existing CPython 3.14 Linux x86-64 wheel from
  `/tmp/opencode/r32-lineage-41d6baa8.E2RM8a/release/e/local-preview-41d6baa8-ffgnf_st/python3.14/`.
  Filename:
  `rustflow_local_preview-0.1.0.dev0+g41d6baa843cc3c7eeea44d9bfb38057193f5149a-cp314-none-linux_x86_64.whl`.
  SHA-256: `f022b74086be19d064ec2a5184d6ba1d6d61bbcbacba907885912f341390c5fe`
  (checked against the existing `SHA256SUMS` and exact-cut qualification output).
- Fixture base: `83816b9b2b087b5fc011152c9dfd87dc3ae5da06`. The installed
  helper sources, ordinary runner/lease/child modules and native schema are
  unchanged between the wheel cut and this fixture base. The diff includes
  separate named-status and configured-placement additions; this fixture uses
  neither. This is matching-use development evidence on CPython 3.14.7, **not**
  exact qualification of `83816b9b` or of this test change.
