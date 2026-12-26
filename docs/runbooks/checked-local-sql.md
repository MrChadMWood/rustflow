> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Check and publish a local SQLite aggregate (LF-DX019)

This recipe uses a closed, synthetic application database and an ordinary
prepared Python task. It publishes only an immutable **native JSON Result
reference**, not the database, its rows, or a version of an external asset.
The database and the RustFlow workspace must be separate.

## Reproduce in a private workspace

From the repository root, use a matching prepared `rflow` CLI and Python
interpreter for the ordinary `profiles/candidates/builder-linux.json` profile.
The [focused recipe test](../../tools/tests/test_checked_local_sql.py) creates its
own workspace and records the public commands and responses. It needs neither
services nor credentials. Set absolute paths for `FLOW` and `PYTHON` first:

```sh
umask 077
work=$(mktemp -d)
HOME="$work" TMPDIR="$work" PYTHONDONTWRITEBYTECODE=1 \
  FLOW_CHECKED_LOCAL_SQL_BINARY="$FLOW" FLOW_NATIVE_TEST_FIXTURE_ROOT="$work" \
  "$PYTHON" -B -m unittest discover -s tools/tests -p test_checked_local_sql.py -v
```

The fresh `checked-sql-*` directory contains `transcript.json`, the workspace,
and `removed-from-use/` with the original request files, preparation inputs,
archives and SQLite bytes. The test moves them out of their execution paths; it
does not delete the evidence or use it for the cold read.

## Operator steps and expected outcomes

1. **Pin input bytes before trusting the project.** In a fresh private directory
   create `sales(amount INTEGER NOT NULL)` with rows 20 and 22. Commit and close
   the database. Copy this quiescent, single-file database to `v1.sqlite`, make
   the copy owner-read-only, and record its SHA-256. The test then changes the
   external source's 22 to 23, closes it and takes a separate `v2.sqlite` copy
   with a new digest. Never use `immutable=1` on the live database or copy an
   active database, including one with uncheckpointed WAL writes.
2. **Stage the old version deliberately.** Copy the [task module](../../tests/fixtures/authoring/checked_local_sql.py)
   to `sql_recipe.py`. In `entry.py`, import `snapshot_total` from `sql_recipe`
   and invoke `snapshot_total('/absolute/private/v1.sqlite', 'V1_SHA256')` inside
   `with DAG('checked-sql') as workflow:` (`DAG` comes from `rflow`). Use
   `python -m rflow.prepare --entry entry.py --module sql_recipe sql_recipe.py
   --out project.rfpy`, then `rflow run project.rfpy --prepared-project
   --interpreter PYTHON --trust-project` with the workspace/profile, JSON flag
   and fresh intent. The task verifies the pin and declares `total` with the
   JSON codec. It returns **42** from v1 even though the application file now
   contains a total of **43**. Capture `snapshot_total` / `total` from that exact
   source-run intent with `rflow asset capture`, as in the
   [native publication runbook](native-publication-candidate.md). Use key
   `demo/checked-sql-total`, scope `production` / `local` / `demo`, producer
   `main`, and empty map metadata. Capture's materialization names the exact
   run's native Result ID; neither ID is the SQLite digest.
3. **Check independently, then publish explicitly.** Seal and register this
   contract using `rflow check seal/register`:

   ```json
   {"kind":"NATIVE_CHECK_CONTRACT_V1","revision":"1","subjects":["data"],
    "predicate":{"kind":"VALUE_EQUALS","subject":"data",
                 "expected":{"tag":"int","decimal":"42"}}}
   ```

   Run `rflow check run` with `contract_id` and `subjects: {"data": "V1_MATERIALIZATION_ID"}`.
   It records PASS on that materialization/Result pair without moving the head.
   Use `rflow asset activate-policy` with that contract/materialization and the
   current `expected_parent` to require the check. Activation alone publishes no
   data. `rflow asset prepare-publication` with the activation event as parent and
   the v1 materialization produces its own required PASS on the exact pair.
   Only `rflow asset accept CANDIDATE_ID` makes 42 visible in `asset published`.
4. **Try the changed version without weakening policy.** Prepare and run the
   same task with v2's path/digest and a fresh intent. Capture the returned 43
   at the same coordinate. Both `check run` and preparation against the current
   accepted parent record FAIL for v2's distinct materialization/Result IDs.
   Explicit acceptance exits 5 (`REQUIRED_CHECK_NOT_PASS`). The earlier PASS
   cannot satisfy v2's requirement; the accepted head, root and binding stay on v1.
5. **Read cold.** Move the owned application file, both pinned copies and all
   preparation inputs/archives out of their original paths. `rflow asset published`
   still reports the v1 binding; `rflow inspect --intent V1_SOURCE_INTENT` returns
   its retained value 42 with the same Result ID. Neither command takes a project
   path or interpreter. Health remains `NOT_EVALUATED`.

The pin is a recipe precondition for a small private fixture with no writers,
not a RustFlow external-version authority, a race-safe capture of an arbitrary
database, or a substitute for SQLite backup. The fixture mutation is a deliberate
operator action. Publication does not detect subsequent external mutations
automatically, watch or refresh the source, or commit, roll back, or reconcile
anything in the external database. This is local development evidence, not
warehouse/object-store, profile, or whole LF-DX019 qualification.

## Preserve the checked history

Back up the RustFlow workspace separately from the application database. Use
new destination directories and the same candidate profile:

```sh
rflow backup --workspace WORKSPACE --output NEW_BACKUP_DIR \
  --profile profiles/candidates/builder-linux.json --candidate-profile --json
rflow restore --input NEW_BACKUP_DIR --output NEW_INACTIVE_DIR \
  --profile profiles/candidates/builder-linux.json --candidate-profile --json
```

On the inactive restore, use `rflow asset published`, `rflow inspect --intent
V1_SOURCE_INTENT`, and `rflow check inspect CHECK_ID` with the restored workspace
and the same profile. In this fixture, they returned the accepted `42` and both
retained check records: PASS for `42` and FAIL for `43`. Replaying even the
original successful `asset accept` command refused with `INACTIVE_WORKSPACE`.
The backup retained neither application snapshot. Back up those files through
SQLite separately if you need them; the native backup is not an external
database backup or permission to resume execution.
