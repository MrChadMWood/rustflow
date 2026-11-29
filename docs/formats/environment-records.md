> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Environment records — passive metadata boundary

`flow-model::environment` and `flow-store::Store::{register_environment,
resolve_environment}` implement a bounded environment-record registry using the
existing single metadata writer. This is preparation for execution-context joins;
it neither grants execution permission nor qualifies a loaded environment.

## Validation and identity

The model uses the shipped `environment` branch of `schemas/records.schema.json`,
sharing the finite compiled-schema checker with definition validation. It checks
exact fields, typed preparation values, dependency-file descriptors, canonical
u64 sizes, blob-digest syntax and the declared closure-status enum. Constructed
values are charged against byte/depth/node limits before schema traversal.
The record ID must be the `environment`-domain hash of the canonical payload,
excluding its own record ID. No schema supplied by a caller is executed.

This candidate admits one descriptor per exact dependency path and rejects
duplicates; it does not normalize or rewrite filesystem path text. A changed
declared interpreter/dependency digest, ABI, context or preparation payload changes
the environment ID. That is an identity property of the supplied metadata, not
proof that the named filesystem bytes were observed or loaded.

## Durable registration and resolution

Registration verifies the live owner and expected generation, validates the
record/profile, then uses the same transaction path as definition registration.
The immutable payload, `ENVIRONMENT_REGISTERED` fact, intent receipt, versioned
projection and counters commit together. Equal records deduplicate; a repeated
intent returns its original receipt, while changed content under that intent
rejects with `INTENT_COLLISION`. Whole-transaction byte limits remain enforced.

Existing environment records are checked before acknowledging re-registration:
stored domain/version/digests, canonical body, content ID, creation sequence,
creation fact and registration receipt must agree. The readers check blob/scalar
lengths before loading them. A valid digest cannot hide malformed metadata or an
unrelated creation fact. Corruption is rejected rather than silently repaired.

`resolve_environment` operates in an owned store session. It loads and validates
the immutable record and its creation/receipt joins, then compares caller-supplied
interpreter identity, interpreter digest and ABI plus the store's selected profile.
Unknown IDs return `ENVIRONMENT_NOT_FOUND`; changed selections return
`ENVIRONMENT_MISMATCH`; a `MISSING` closure returns `ENVIRONMENT_UNAVAILABLE`.
It does not substitute an interpreter or run environment preparation.

The checked immutable-record reader is shared with passive plan inspection at an
explicit read cut. Records created after that cut are refused before payload
loading; see [plan-context.md](plan-context.md). This does not turn the owned
environment resolver itself into a passive snapshot API.

Closure status is preserved. `OPAQUE_NONCACHEABLE` is not upgraded, and
`VERIFIED_DECLARED` is a declaration, not certification produced by this API.
The resolver does not probe dependency files, verify loaded libraries, grant
credentials, enable reuse, create a launch, or produce `CommittedPermit`.
An authoritative plan and actual capture/approval/consumed-input checks are still
required before Python task dispatch. Concurrent passive snapshot inspection is
separate from this owned-store resolver.

## Executed boundary tests

```sh
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_environment_store.py -v
```

Nine real native/store tests cover registration/resolution, deduplication, intent
collision, changed declared dependency identity, mismatched interpreter/ABI,
unknown/missing environments, malformed records, profile conflicts, stale owners,
transaction/read budgets, corrupt creation/body metadata and lost registration
ACK after an actual owner kill. No launch is created by these operations.

The fixtures explicitly use **declared synthetic environment metadata**. They
qualify this local metadata boundary, not actual loaded dependency closure,
environment capture races, supported interpreter families or full VT-AUT-009.
Initial red controls included the missing example target and acceptance of corrupt
creation sequences/fact digests on resolution or re-registration; the latter now
reject. Shared definition-registration behavior is checked by the existing suite.
No frozen schema, dependency graph or SQLite schema was changed in this increment.
