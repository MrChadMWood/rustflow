> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Owner-scoped trusted-compilation approval

This implements only the existing `ApprovalRecord.scope_kind = TRUSTED_COMPILE`
role from D04/D15. The local explicit mutation is
`Store::approve_trusted_compile(expected_owner, intent, scope)`. Its input is
exactly a nonempty, unique `source_snapshot_ids` set plus `environment_id`.
The source set is sorted for identity; it is not an execution/import order.

The subject digest binds that set, environment, workspace, incarnation and
profile. Source records and actual retained bytes are checked; environment
metadata must exist and not declare MISSING. This does not certify loaded
dependency closure or approve the separate capture/redaction policy.

## Observed action and durable provenance

The mutation observes the actual local UID as `local-uid:<uid>`, obtains an audit
UTC value from SQLite, and creates a fresh `approval:r128` event ID. Neither an
operator identity, arbitrary role, timestamp nor an `approved` flag is accepted
from caller-supplied approval JSON. The action is explicitly local and same-user;
it is not remote identity authentication, a human review, or protection against
an actor capable of rewriting the entire private database consistently.

Policy bytes, approval payload, `TRUSTED_COMPILE_APPROVED` fact, intent receipt,
projection and counters commit through the existing fenced writer. Because an
event ID does not hash its payload, the fact/receipt independently binds the
approval payload digest. The loader checks that binding before trusting any
payload actor, subject or policy field. Equal-intent replay preserves the original
approval and receipt; it does not mint another approval or renew validity.

## Exact validity policy

The implementation-generated `TRUSTED_COMPILE_OWNER_GENERATION_V1` policy has
exact fields: `kind`, `workspace_id`, `incarnation`, `owner_generation`,
`profile_id`, and canonical positive `max_owner_elapsed_ms`.

Validity requires the same live OS-held owner and metadata generation. Its budget
is the selected profile's finite `invocation_deadline_ms`, measured monotonically
from entry to the current `Store::open` call. This is an owner-session approval
bound, not a new claim that every command phase enforces the overall invocation
deadline. Wall-clock audit text is never used to extend or reconstruct validity.

`Store::compile_authorization` produces an opaque, nonserializable value borrowing
the live store. Consuming it through `authorize(scope)` rechecks subject, owner,
stored provenance, retained bytes and the original deadline. A newly acquired
owner cannot reuse the old approval (`STALE_APPROVAL`); a held value cannot extend
the budget (`APPROVAL_EXPIRED`). An explicit new command can record a new approval
for a later owner. The API currently creates no supersession chain.

## Trust is not launch or release authority

`CompileAuthorization` cannot replace `CommittedPermit`, release a worker gate,
import a module or approve a task result. A future trusted builder must combine
this trust check with durable gated launch and actual environment/source checks.
The [single-source trusted builder](trusted-builder.md) now exercises that
combination; it does not invoke declared task bodies or implement general task
dispatch. `prepare_inputs` returns owned data while a separate fresh authorization
check is still required immediately before dispatch.
This path cannot issue EFFECT, PUBLICATION, PROFILE, PERFORMANCE or DISTRIBUTION
approvals. Existing genesis-only policy remains invalid for execution roles;
arbitrary policy flags remain non-authoritative. Task admission remains BLOCKED.

The implemented tests issue approvals only for their explicitly generated fixture
source sets. No project-wide trust, supported-profile approval, release permission
or independent critical review is inferred from them.

## Evidence

```sh
CARGO_HOME="$PWD/.cargo-home" cargo test -p flow-model --test approval --locked --offline
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_plan_context.py -v
```

Three model cases cover subject-set identity, record roles and finite policy
bounds. Nine added actual store/process cases cover current-owner checks, subject
mismatch, owner changes, monotonic expiry while holding a value, payload tampering,
retained-byte changes, lost reply/replay, current-generation rechecks, and rejection
of caller-selected operator/role fields. No fixture source is executed and no
launch is created by approval alone. The initial red run found the missing driver;
the tampering control then exposed a late integrity check, which was moved before
payload-derived lookup. Source/SQL schema and dependencies were not changed by
this increment; existing receipts remain bound to their original source snapshots.
