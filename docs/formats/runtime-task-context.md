> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Construction-backed runtime task context — checked prerequisites

`flow-model::task_context`, `Store::review_construction_task` and the `task_context`
development example join an explicit operator run request to one task from a
completed construction. This increment checks prerequisites; it issues neither
`CommittedPermit` nor typed `EXECUTE_PERMISSION` and never imports task code.

## Restricted run intent

The D06-shaped normalized intent has exactly `schema_version`, `command_id`,
`workspace`, `operation`, `arguments`, `profile_id`, `trust_grants` and
`expected_incarnation`. Operation is `run`. Arguments are exactly
`construction_id`, `construction_request_digest` and `task_path`. The construction
identifier is the original construction command ID, not a new ID domain. The
digest prevents substituting a different construction command's content.
The workspace field is its resolved identity rather than a filesystem locator.

This internal subset supports one named task and no caller input overrides or
nonempty trust grants. Unknown fields, wrong ID domains, noncanonical paths and
other operations reject. Reuse of an ID already bound to another mutation yields
`INTENT_COLLISION`. No new run intent, plan or launch is persisted by review;
public run/apply command integration and runtime admission remain pending.

## Checked joins

The store verifies its OS owner, actual generation and finite invocation budget
before reading and rechecks ownership and metadata cut before returning.
It loads the grouped construction, validates its members/receipt and approval
history, and checks that the exact requested task exists in the definition.
Historical compile approval is provenance, not renewed task permission.

Source map, snapshot, environment and implementation fingerprint stay joined to
the construction. Retained bytes are rehashed; the original source path is not
reopened. Interpreter identity/digest/ABI match the caller-observed selection and
profile. The native example independently checks the qualified prepared interpreter
image/location. This does not certify the full loaded stdlib/dependency closure.

The pilot supports top-level Python callable names in the captured module,
independent tasks and literal bindings. Descriptor/nested lookup, context/secret/
output bindings, custom validators and mapped/partitioned/branched/continued tasks
reject. Callable names are data here; callable existence/type and actual imported
AST must be rechecked inside a freshly permitted worker, not through imports
during review.

Literal bindings become an exact Value map. Strings resembling expressions or
shell syntax remain text; absent entries stay absent and explicit null remains
tagged null. Configuration and output/effect descriptors are preserved as data,
not evaluated or declared complete.

Static resource-fit checks compare workers, CPU, memory, staging, log memory/spool
and named external resources with configured capacities. One fresh worker is the
only supported worker count. Unconfigured external resources have no available
capacity. These checks do not reserve resources, enforce OS memory limits or
authorize overlap; those are separate admission steps.

## Result and remaining authority

The bounded report includes source/callable/implementation/input joins, declared
outputs/effects, resources and policy classifications. It always returns
`admission_status: BLOCKED`, `execution_authorized:false` and
`resource_reservation_committed:false`. Builder fixtures now register a
[finite task policy](execution-policy.md), classified as matching the task role
and profile while still reporting `authorized:false`. Historical genesis-only
references remain wrong-role; missing capture policy stays explicit. Matching
policy does not commit runtime admission or permission.

The separate [runtime-admission path](runtime-admission.md) now requires matching
execution/capture policy provenance and commits the plan, resources and closed
launch intent atomically. The review report itself still commits nothing. Remaining
permission, registration, in-worker callable/AST validation and completion/output
handling must be implemented before task bodies can run. Ordinary execution
intent is separate from compile trust; no generic approval role is invented or
inferred by this inspector.

## Executed evidence

```sh
CARGO_HOME="$PWD/.cargo-home" cargo test -p flow-model --test task_context --locked --offline
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_trusted_builder.py -k task_context -v
```

Four model cases check exact run arguments, literal-value preservation, callable
names and all resource dimensions. Four real builder/store cases construct a
model first, then check context without imports or another launch, including after
original source deletion. They reject wrong tasks/construction digests, request
mismatches, command-ID reuse, stale ownership, unreviewed interpreters and changed
retained bytes. The initial red run observed the missing `task_context` example.
The original review-only increment changed no SQL schema. The later admission
table/index changes the exact candidate schema without migration; dependencies
are unchanged. Previous receipts remain source-bound. LF-T006 is incomplete.
