> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# LF-T007 native managed-output slice exit

This is a historical recipe. On the maintained checkout both `--task-exit`
and `record_artifact_progress.py` return `4/BLOCKED`. Run the procedure below
only at the original recorded source cut with its matching inputs.

The implemented candidate is one opaque argv file result, not the complete
workflow/check/publication/reuse lifecycle. At that cut, root `todo.md` was the
status authority. Read `qualification/reviews/LF-T007/task-exit-audit.md` and the exact
LF-T007 contract before deciding that its bounded exit is met.

## Read-only readiness

```sh
.venv-dev/bin/python -B tools/record_slice.py LF-T007 --task-exit --plan
```

This command has been exercised. READY_TO_EXECUTE_CHECKS is permission to run the
recipe, not recorded task completion or profile approval. BLOCKED lists actual
input/source/evidence collisions. The preview is capped at 32 entries with full
count/digest; admission uses the complete dirty list. It does not stage, commit,
rewrite prior evidence, exempt tracked harness state or execute product tests.

## Source checkpoint and execution

Keep original staging/harness work intact. The existing isolated-worktree snapshot
helper can copy inspected product source to a separately registered clean worktree;
review the actual diff, configured identity and source/lock bindings before a
checkpoint. Never turn dirty progress into a fictional clean revision or overwrite
an earlier receipt. Prepared offline Cargo/Python inputs must be available at the
selected root; a guessed toolchain, lock or support approval is not a substitute.

The explicit LF-T007 task-exit mode selects the native managed-output recipe.
Its clean execution is now recorded for checkpoint `0d39ca3ac808` in the isolated
`target/a7` worktree, with verified evidence retained at the task path below. The
main dirty workspace was not promoted or used as a clean source revision.
It requires fresh locked/offline nonincremental dev tests and release size binaries,
dependency/fmt/Clippy, relevant Rust/developer/reference suites, no ignored/filtered/
skipped tests, named real packet oracles and retained executable identities.
Actual 1 MiB and 5 GiB outputs must commit and reopen natively without Python;
independent expected digests, retained safe files and executed binary identities
are checked. Retain all committed results and explicit failed outcomes.

The create-only exit path is:

`qualification/tasks/LF-T007/<actual-checkpoint>/managed-output-linux-candidate/receipt.json`

Initial/final source must stay clean and at the same revision. Examine the receipt,
raw logs/packets, size campaign and substantive review before marking DONE in the
live ledger. A helper PASS cannot establish approval authenticity or whole-case
coverage. The receipt retains NOT_RUN dispositions for full joined procedures and
PARTIAL_COMPONENT_ONLY product qualification.

## Development evidence before a clean exit

At the recorded cut, `tools/record_artifact_progress.py` is a create-only dirty progress recorder.
Its output-and-sizes scope exercises the same named-oracle/size admission against
fresh real evidence and records readiness separately. An expected dirty BLOCKED
plan never becomes a task exit. Scoped durability-only runs explicitly leave the
size probe NOT_RUN and cannot satisfy the mandatory size requirement.

Process death, syscall ENOSPC/EIO and real WAL/file-limit denial are not physical
device or power-loss qualification. General live-worker recovery, full GC/erasure,
workflow provenance/publication, calibrated RSS/IPC/performance, supported profiles,
independent critical review and release gates retain their original scoped meaning.
