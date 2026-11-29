> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Python right-shift control sequences — LF-T011 candidate

Installed and verified builder/worker SDKs now support finite built-in lists and
tuples on one side of an OutputRef right-shift:

```python
first >> [left, right] >> last
first >> (left, right)
(left, right) >> last
```

These expand to ordinary CONTROL edges between individually visible task paths.
They do not pass output values, create DATA bindings, merge tasks or create a
Python scheduler. The native model still owns link, duplicate-edge and cycle
validation. Duplicate references are not silently deduplicated.

## Atomic expansion and bounded syntax

Each operator validates the entire sequence's same-DAG OutputRefs and remaining
1024-edge SDK capacity before appending any edges. The original native profile
graph limits apply independently afterward. An invalid or oversized batch adds
no prefix edges, including when authoring code catches its error and continues.
Atomicity is per operator, not a transaction over a multi-operator expression.

Fan-out returns the original right-hand sequence; fan-in returns its right-hand
OutputRef, preserving chained diamond wiring. Empty built-in lists/tuples are
explicit zero-edge expansions. They are not empty mappings, skip facts or output
presence. Only exact built-in list/tuple sequences are expanded. Generators,
arbitrary iterables, nested sequences and foreign-DAG members reject without
implicit iteration or flattening. Direct list-to-list operators and group-object
wiring are not added by this increment. Trusted Python can still mutate its own
objects; this is ordinary SDK atomicity, not same-user hostile-code isolation.

## Unchanged SDK budget and guard factoring

The complete source is 16330 bytes under the unchanged four 4096-byte fragments /
16384-byte ceiling. Early development byte checks exceeded the ceiling before
factoring; no product execution under a widened ceiling was accepted.

Shared synchronous-function checks preserve FunctionType/async/generator gates;
Task still separately rejects lambdas, closures and local qualnames. Identical
read-only assignment/deletion refusals share each class's existing error path.
TaskContext and ManagedInputFile remain read-only with the same error messages.

ManagedFile and ManagedInputFile share one bound-open implementation. Both retain
NOFOLLOW/CLOEXEC, fstat device/inode matching and single-link checks with descriptor
cleanup on failure. Only output opens truncate after these checks. Read opens
remain O_RDONLY/rb and additionally verify size, mtime, ctime and 0600 mode; they
never truncate. Native content guards, permissions and publication checks are
independent and unchanged. Actual SDK/environment digests change normally; old
evidence keeps its old source scope rather than being resealed.

## Verification and remaining scope

Thirteen native/SDK controls cover the delivered diamond fixture, list/tuple and
empty syntax, return identity, invalid/foreign/nested/oversized batch atomicity,
generator non-iteration, installed-package parity and native duplicate/cycle
refusal. An actual source-bound release binary executes all four diamond tasks
under the original profile, with correct per-task values and control ordering,
then replays without source or Python. Release mode is explicit functional
evidence, not performance qualification or a reason to enlarge task deadlines.

The real file workflow suite covers the factored open guards, including a new
worker test for assignment/deletion refusal on both context and managed input.
The initial missing-sequence failure is retained under
qualification/progress/LF-T011/sequence-wiring-reproduction/.

Named/optional outputs, complete group wiring, branch/callable semantics, declared
consumer contracts/type conflicts, parity, clean task exit, independent review,
recovery/support/license/distribution/performance/release remain open.
