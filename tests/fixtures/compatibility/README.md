> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../../../docs/architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Exact compatibility readers

The tests listed in `cases.txt` require the exact executable at each named
compatibility cut. They do not find readers in old workspaces, qualification
packets, the current build, or `PATH`. Ordinary current-behavior tests continue
to build and run maintained source without these inputs.

## Supply inputs

`readers.json` pins the size and SHA-256 of each executable. Its origin fields
are provenance only, not paths that tests open. For each required role, set
`RUSTFLOW_COMPAT_<ROLE>` to the executable's absolute path (uppercase the role
and replace hyphens with underscores). For example:

```sh
export RUSTFLOW_COMPAT_ASSET_GRAPH_1=/absolute/local/artifacts/asset-graph-1
export RUSTFLOW_COMPAT_PRE_TIME_GRAPH_3=/absolute/local/artifacts/pre-time-graph-3
PYTHONPATH=tools/tests python -B -m unittest -v \
  test_view_declarations.ViewDeclarations.test_view_successor_fences_asset_graph_one_reader_and_keeps_portable_view_meaning
```

For all listed cases, supply all roles and run from the repository root with
the prepared Rust and Python dependencies (including `jsonschema`):

```sh
mkdir -p target
export CARGO_TARGET_DIR="$PWD/target/rs-readers" CARGO_BUILD_JOBS=2
python3 -B tools/project.py test-tools --compatibility
```

The harness checks the opened file's exact size, bounds the read, and verifies
the digest before execution. It copies each verified input into the test's
own output directory and probes CLI `--version`. It initializes a fresh real
store and checks a SHA-256 over the complete `record_contracts` object in its
`lf/2` header (UTF-8 JSON, sorted keys, no whitespace). Version text alone
cannot distinguish these historical builds. The historical workflow driver is
a separate binary with no version command: its size and digest identify the
build, its argumentless usage is checked, and the cancellation test verifies
its `read-cancellation` capability on the populated old store, compared against
the current driver. No header is fabricated or edited to simulate a reader.

These fingerprints were transcribed and verified from the frozen baseline.
Development receipt revisions can refer to the base of a mixed source tree,
not an exact clean rebuild reference. No executable, archive, or redistribution
approval is included. A local operator with access to the frozen baseline can
copy the named executable out once using the provenance record; the tests
thereafter only need the supplied copies. A checkout without admissible bytes
fails by naming the missing role, environment variable, and expected digest;
it cannot count these cases as passing. A supported way to reproduce or obtain
the readers without private history remains unresolved.

## Native task-log compatibility

The native v1 task-log reader case uses a separate executable and closed v1
workspace. It does not discover them through qualification logs or ambient
environment variables. Keep both supplied artifacts stable throughout the run:

```sh
python3 -B tools/project.py test-native --offline \
  --case workspace::task_logs::tests::native_v1_compatibility_v2_binding_duplicates_stale_inventory_and_shared_quota \
  --input FLOW_TASK_LOGS_V1_READER=/absolute/path/to/predecessor-flow \
  --input FLOW_TASK_LOGS_V1_WORKSPACE=/absolute/path/to/closed-v1-workspace
```

The test verifies the exact predecessor executable (SHA-256
`c84fc2b79a7b0b420a17fef6d5f0a0409202add3d88252f72173dbc7c8a35f4e`) and
copies only the named, hash-bound workspace inputs (including its empty lock
files). The current writer
publishes a v2 report on the copy and the actual predecessor still reads only
v1. The current native v1/v2 checks run independently without a predecessor.
The old store contains host-specific provenance, so these inputs are not
shipped, and their supported reproduction and distribution remain open.

## Assertion disposition

| Case in `tools/tests/` | Reader inputs | Retained assertion |
| --- | --- | --- |
| `test_mixed_declarations`: graph semantic successor | `pre-asset-graph`, `pre-time-graph-3` | Exact required-contract delta, old declaration/resolve and portable record identity, two crossed refusals without mutation. |
| `test_view_declarations`: VIEW reader fence | `asset-graph-1`, `pre-time-graph-3` | Graph 1/3 contract comparison, old VIEW construction and exact portable meaning, two crossed refusals without mutation. |
| `test_registered_targets`: graph 2/3 | `asset-graph-2`, `pre-time-graph-3` | Graph 2/3 contract comparison, matched binding identity/portability, two crossed refusals without mutation. |
| `test_time_axes`: TIME binding | `pre-time-graph-3`, `time-binding-invocation-1` | TIME-only delta over same physical schema, old label identity and portable inspection, both crossed store refusals without mutation. |
| `test_time_invocation`: invocation 1/2 | `time-binding-invocation-1`, `time-invocation-2` | Invocation-only delta over same physical schema, populated successor and crossed refusals without mutation. |
| `test_partition_membership`: typed membership | `time-invocation-2`, `typed-membership-publication-1` | Membership-only delta over same physical schema, equivalent portable label seals and crossed refusals without mutation. |
| `test_partition_completeness`: publication 1/2 | `typed-membership-publication-1`, current CLI | Publication delta plus individually named successor contracts, same physical schema and crossed refusals without mutation. |
| `test_mapped_execution`: invocation 2/current 3 | `time-windows-invocation-2`, current CLI | Populated matched runs and source-free inspection, separately named successor contracts, and crossed refusals without mutation. |
| `test_required_window_execution`: pre-window/window | `mapped-pre-window-invocation-3`, `required-window-time-2` | Populated matched runs with omitted window fields, invocation 3 on both sides, window and TIME deltas, same physical schema and crossed refusals. |
| `test_future_calendars`: TIME 1/2 | `required-window-time-1`, `required-window-time-2` | Populated matched runs, TIME-only delta over same physical schema and crossed refusals without mutation. |
| `test_predecessor_readers`: predecessor and workflow-members fences | `required-window-time-2`, `partition-predecessors`, `workflow-members-pre-cancellation` | Two adjacent exact one-key comparisons, populated mapped runs with omitted predecessor fields and crossed refusals without mutation. |
| `test_python_workflow`: cancellation required-contract fence | `workflow-members-pre-cancellation`, current CLI and driver | Old CLI refuses new store; current driver cannot cancel on old store or create facts/admissions. |
| `test_python_workflow`: cancellation outcome | `cancel-v1-flow`, `cancel-v1-driver`, current CLI and driver | Exact named contract deltas over same physical schema, old CLI refuses new store, current driver refuses cancel/finish on old store but reads equivalently to old driver without completing tasks. |

The six formerly implicit historical successors are now named inputs, not
replacements for the test's current build. In the tests that compare against
current source, `builder-cycle-diagnostic` and `blueprint-provenance` are named
where applicable and checked at revision 1, not ignored in the equality check.
