> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Planning requests, policy declarations and live-owner review

This increment implements the D06 `CommandIntent` boundary for planning over
already named context. It does not implement `run`, `apply`, trusted compilation,
policy approval or task execution.

## Exact supported intent

`flow-model::plan_request` accepts these eight fields, with unknown fields rejected:

- `schema_version`: 1;
- `command_id`: fresh/retried `command:r128` identity;
- `workspace`: resolved `workspace:r128` identity, not a filesystem locator;
- `operation`: `plan`;
- `arguments`: exactly `definition_id`, `source_map_id`, `environment_id`,
  and `selected_units` using the shipped OutputUnit shape;
- `profile_id`: the selected profile identity;
- `trust_grants`: an explicit empty array in this candidate;
- `expected_incarnation`: the workspace incarnation identity.

The CLI-location resolution and broader command argument vocabularies remain
separate work. Nonempty trust grants and other operations reject rather than
being interpreted or silently dropped. Formatting options are absent from this
normalized intent. All supported arguments, including exact ordered selection,
are included in its canonical idempotency digest. Duplicate units and malformed
identities/values reject under the materialized byte/depth/node bounds.

## Durable binding and cut semantics

`Store::register_plan_request` verifies owner/generation and workspace/incarnation/
profile, then atomically stores the immutable command body, `PLAN_REQUEST_BOUND`
fact, intent receipt and versioned projections. The `plan_requests` table is a
request registry, not a task queue. Same-intent replay returns the original
receipt; changed content yields `INTENT_COLLISION`. It creates no launch or plan
record and cannot issue `CommittedPermit`.

The snapshot reader verifies bounded body/digest, creation fact, operation,
receipt and committed sequence. A missing projection with a binding fact is
corruption, not an unregistered request. A request first registered after the
captured cut remains `NOT_REGISTERED_AT_CUT` for that reader, preserving its old
view. A new reader can observe `MATCHED` after checking the plan's context IDs
and exact selected units against the stored operator request. A planner cannot
drop or add units by presenting a different self-consistent plan hash.

Inspection of an unregistered planning proposal remains possible, with an
explicit unresolved request binding. A matched planning request proves only
planning selection/context binding; it does not authorize execution or imports.

## Policy classification and owner recheck

Policy inspection bounds and checks stored bytes, domain, version and canonical
identity. The implemented genesis policy is checked against the actual genesis
policy ID and exact `EMPTY_GENESIS_ONLY` payload. It yields `POLICY_ROLE_MISMATCH`
when offered as plan-expiry/capture authority. Missing references are
`POLICY_NOT_FOUND`; other kinds are `POLICY_SEMANTICS_UNSUPPORTED`. An `approved`
or `allow` field in arbitrary data is never interpreted as authorization, and raw
unsupported policy bodies are not reflected in diagnostics.

`Store::review_plan_admission` uses a snapshot opened from a clone of the held
workspace directory descriptor, checks current context, and rechecks the OS owner,
actual generation and metadata cut before returning. It returns a bounded
`admission_status: BLOCKED` diagnostic report with `execution_authorized:false`,
not an executable token. Finite task-policy prerequisite checks now exist, while
runtime task admission and permission remain pending. The
separate [owner-scoped trusted-compile approval](compile-approval.md) cannot clear
task admission, capture, expiry or release gates. Merely acquiring ownership or
matching a request cannot clear them either.

## Executed boundaries and limitations

```sh
CARGO_HOME="$PWD/.cargo-home" cargo test -p flow-model --test plan_request --locked --offline
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_plan_context.py -v
```

Three model cases cover the normalized shape, reference domains, unsupported
operations/trust grants, duplicate selections and budgets. Nine additional real
store/process cases cover request replay/collision, added/dropped selections,
actual owner death before reply, old-cut stability, corrupted/deleted bindings,
generation change after a pause, and denial of genesis or self-asserted policy
authority. The initial red request-registration test returned `ARGUMENTS` before
the driver/API existed. Existing source, environment, plan and supervisor cases
remain in the same suite.

The new request table changes the exact candidate SQLite schema digest. Old
candidate workspaces reject; no migration or frozen-baseline edit is implied.
Execution-command authorization, actual scoped approval/expiry/capture-policy
handlers, implementation/environment/consumed-input checks, resource admission
and Python task dispatch remain pending. No live-owner report is a saved-plan
apply receipt, release qualification, or independent critical review.
