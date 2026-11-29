> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Finite fresh-task execution policy — candidate semantics

`flow-model::execution_policy` defines the internal `FRESH_TASK_EXECUTION_V1`
payload, hashed in the existing `policy` domain. The store registers it through
the fenced record transaction and inspects it at a captured metadata cut.
This is a policy prerequisite, not operator run authorization, profile approval,
a resource reservation or a gate-release token.

## Exact materialized fields

The payload contains exactly:

- `kind`, `profile_id`, `worker_mode: FRESH`;
- `task_deadline_ms`, `invocation_deadline_ms`, `grace_stop_ms`, `force_reap_ms`;
- `retry_count: "0"`, `log_overflow: FAIL_CLOSED`;
- `requires_explicit_run: true`, `requires_retained_source: true`;
- `publication_authority: false`;
- `resource_capacities`: workers, CPU, memory, staging, log memory/spool and
  configured named external resources.

Counters retain canonical string encoding. Deadlines and stop/reap budgets must
be finite and nonzero; task deadline cannot exceed invocation budget. CPU, worker,
memory and log capacities must be positive. Nonzero retry profiles are unsupported
by this pilot. Zero never means unlimited; unknown allow flags and reusable-worker
modes reject.

The validator compares the complete payload with values materialized from the
selected operational profile. A rehashed policy with any differing field/value
is still a mismatch. The profile remains a candidate: storing its finite values
does not qualify a platform or establish OS-enforced resource limits.

## Durable provenance and role isolation

`Store::register_task_execution_policy` validates shape, identity and selected
profile, then atomically records immutable payload, registration fact, intent
receipt, projection and counters. Repeated intent returns its original receipt;
equal content deduplicates. Existing records must pass creation/receipt joins
before re-registration.

`Snapshot::inspect_policy` checks known bytes, profile and registration provenance.
For `TASK_EXECUTION`, valid policy reports `POLICY_PREREQUISITES_MATCHED` with
`authorized:false`. Other roles, including capture, plan expiry and publication,
receive `POLICY_ROLE_MISMATCH`. Matching bytes without the registration fact do
not satisfy this check. Missing, unsupported or corrupt policies cannot substitute.

Existence is cut-bound: a later registration remains unavailable to an old reader
even when a new snapshot matches it. Inspection/registration execute no policy
code and interpret no approval flags. Genesis-only policy keeps its original role.

## Builder and runtime integration

The trusted-builder fixture registers this policy before construction and binds
its ID into launch request, grouped outcome, definition and task references.
Grouped validation requires registered policy provenance, not just an identifier.

Task-context review checks this role/profile. The separate admission path now
requires a registered nonsecret-source policy and atomically reserves resources
with runtime records and a closed launch intent; typed execution permission,
imported-code/callable checks and completion/output-slot lifecycle remain pending.
Matching policy removes only the execution-policy prerequisite and produces no
`CommittedPermit`.

This replaces the earlier builder pilot's genesis-policy placeholder. Old receipts
remain evidence for their recorded sources, not this stronger check. No SQL schema,
frozen record schema or dependency graph changed. The new payload is a finite
compiled implementation contract, not a generic user-provided policy schema.

## Executed controls

```sh
CARGO_HOME="$PWD/.cargo-home" cargo test -p flow-model --test execution_policy --locked --offline
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_execution_policy.py -v
```

Three model cases check bounds, rehashed malformed/unbounded fields, role and
profile mismatches. Seven actual store/process cases cover role isolation,
registration/replay, owner death before reply, stale ownership, content-ID errors,
corrupt/fabricated provenance and old-cut exclusion. The initial red run found
the missing example. Builder/context cases verify integration without executing
task bodies. Runtime admission, full qualification and release claims remain pending.
