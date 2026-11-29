> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Output-set candidate stores — LF-DX004

The current candidate uses exact SQL identity
`56d398e7b46b666929b02b3235afe9f4d6720d370f684d317004c5563dabc537`.
[The transition matrix](../formats/candidate-store-transitions-v1.json) enumerates
the five retained output/SDK predecessors and their matching reader receipts.
This is a candidate-format boundary, not a released-version support promise.

## Current stores

Use the exact selected candidate profile and current native reader. Initialization
replay and passive inspection preserve workspace and accepted-root identity;
execution/completion separately validate task/attempt/port and native file proofs.
Multiple file outputs use one stage per port and one atomic metadata acceptance.
Optional omission retains its native stage without producing a Result. Failed
execution never becomes optional absence. Installed but unreferenced blobs after
a refused completion are not accepted data and do not authorize rerunning work.

## Earlier or unknown stores

The current reader/writer refuses with `UNSUPPORTED_STORE_SCHEMA`. Keep the
original workspace and its receipts, schema bytes, artifacts and matched reader.
Do not alter the stored digest, create compatibility views, recreate the workspace
at the same location, or treat a failed open as execution permission. There is
no supported in-place upgrade or inactive import in this candidate. LF-DX025/
LF-T034 retain the full import/upgrade and inactive-backup obligations.

Historical examination uses a matched reader against an independently retained
copy under that reader's original profile/contract. The automated transition
fixture runs hash-verified private copies of archived native binaries against
new disposable historical stores. It never changes executable permissions on
archived originals or tests writes against original user stores. Current reads
and initialization writes refuse; the old matched reader can still inspect its
fixture afterward. These tests cover empty initialized histories, not populated
historical output decoding or migration.

SQLite read-only opens may materialize WAL/SHM coordination sidecars. The oracle
requires every pre-existing regular-file byte to remain unchanged and any newly
created WAL to remain empty. A restored backup is inactive and grants no local
or remote continuation authority.

## Verification

From the prepared repository root:

```sh
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_candidate_store_transitions.py -v
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_file_output_sets.py -v
```

These commands have run successfully on the prepared Linux candidate. The
historical transition test requires the exact archived binaries referenced by
the matrix's retained receipts; a missing archive is a failed precondition,
not a skipped pass or permission to fetch/build an invented historical reader.
