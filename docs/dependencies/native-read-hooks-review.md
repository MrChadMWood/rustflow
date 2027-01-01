> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native bounded-read hooks feature — internal candidate review

The native asset/check foundation enables the existing locked `rusqlite/hooks`
feature to bound nested SQLite proof work through one operation-scoped progress
handler. No crate version, checksum, package or Cargo.lock edge changes relative
to the serde-derive successor. The 42-package set remains unchanged.

Inspected locked rusqlite 0.40.2 `src/hooks/mod.rs:425–439`: the safe API checks
connection ownership, installs a `Send + 'static` closure and interrupts an
operation when the callback returns true. Interval 1 avoids repeatedly giving
short statements an uncharged remainder. The native callback uses atomics and
the captured monotonic deadline, not SQLite calls, credentials or provider I/O.
This adds no application `unsafe` code, dynamic extension load, second writer,
process monitor or live observation receiver.

`flow-store/src/read_operation.rs` shares one meter through nested proof readers,
and bounds explicit traversal and completion/proof recursion. It caches only
completed immutable proofs during one synchronous operation, with context
cut/owner included where required. Cached Values remain finite retained metadata,
not a measured aggregate RSS bound or task-reuse authority. Snapshot lifetimes
remain anchored to opening. Rust parsing/hashing steps retain individual document
bounds; the deadline is cooperative, not hard preemption within those steps.

Independent review identified SQLite's post-commit progress callback boundary.
The final admissibility check and response admission now precede an explicit
commit handoff. After that handoff, metering cannot relabel a durable write as a
late ordinary budget refusal. Genuine commit/ACK IO uncertainty retains the
existing same-intent receipt path. Pinned-SQLite tests sweep remaining work around
COMMIT, verify postcommit expiry preserves success, and verify precommit
interruption rolls back and leaves the connection usable.

`qualification/candidates/sdk-bundle/workspace-inventory-read-hooks-v3.json`
collected a fresh OSV query on 2026-10-20 for all 42 exact upstream versions:
zero findings/errors. `tools/dependencies.py check` passes current extracted
sources, archives, feature graph and policy. Earlier inventories and evidence
remain unchanged. This is a self-review, not independent release review; source-bound native
qualification, independent product review and release/legal clearance are
separate obligations.
