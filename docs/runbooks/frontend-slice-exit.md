> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# LF-T010 bounded native frontend slice exit

This is a historical recipe. On the maintained checkout `--task-exit` returns
4/BLOCKED; the commands below describe the recorded source cut with its exact
prepared inputs. Current frontend progress does not read workspace state or old
exit packets. If needed, check a supplied state separately with
`python3 -B tools/project.py check-progress --state /absolute/path/to/state.json`.

Run read-only admission from the selected repository root:

```sh
.venv-dev/bin/python -B tools/record_slice.py LF-T010 --task-exit --plan
```

BLOCKED returns 4 and reports exact missing/unsafe inputs and tracked/untracked
entries, including harness state. No check/build/receipt is executed by --plan.
READY_TO_EXECUTE_CHECKS means only that the candidate recipe can run; it does not
mean tests passed, approval is authentic, the task is complete or release is ready.
Do not weaken clean admission or stage/reset the preserved mixed main tree to make
it pass. Prepare an isolated reviewed source checkpoint when actually ready.

From a fully clean selected source, the same command without --plan invokes the
prepared offline Python recorder with the exact candidate profile/task output path.
The executor refuses --focused exits and preserves create-only evidence. No
untracked-harness exception is supported for this task.

The recipe requires named dependency/provenance, external-source controls, frontend,
lifecycle, access, aggregate, component Rust, independent local-ref, published corpus,
exit-negative controls, fmt, Clippy, workspace Rust, complete developer/reference,
ledger and frozen source checks. The actual current source/lock/profile/foreign
inputs and predecessor LF-T009 candidate receipt are joined, not just filenames.

Native packets must retain their distinct meaning: actual code/error envelopes,
source/corpus identities and typed values/geometry, independent assertions/exports,
real lifecycle cut matrix, parent-death/readback/reap/EOF, reference-only detector
positives, exact body consumption and held-header atomic refusal. Missing/duplicate
or relabeled packets, skipped/filtered/failed batches, altered source/raw/binary,
incoherent runtime image bindings and preexisting output all block exit.

Schema-v2 recorder evidence binds both source/observation manifests by actual digest
and size. Every raw stream and retained binary is read/rehashed. Per-batch runtime
binary digests and observed image identities bind packet processes to the retained
flow artifact. Initial/final clean source is mandatory for task exit; progress keeps
its actual dirty entries and never gains exit status by relabeling an old receipt.
Receipt publication happens only after the complete joins. Readiness is retained as
a hashed snapshot, not a second live task ledger or an approval record.

These executable checks are fail-closed consistency/coverage admission, not proof
that an operator or reviewer is genuine or a sophisticated fabricated history is
authentic. Independent critical review remains LF-T041/release work. The bounded
candidate task receipt is not whole Q08/Q09, normalized Definition/component/parity /
expansion, supported-platform/profile, performance/license/distribution or release
approval. At the recorded cut, actual source-bound results had to be reviewed
before updating the then-current `todo.md`.
