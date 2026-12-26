> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native layered task configuration candidate

LF-T009 component; D03.3/D04, CFG-1 and partial VT-AUT-007/VT-YAM-005.
Prepared Python/Linux candidate; no task exit, frontend parity, deterministic
reuse or supported-profile qualification follows.

## Authoring boundary

`@task(configuration=REQUEST)` carries one existing structural CFG-1 request.
REQUEST has `schema_version`, `schema`, all six ordered `layers`, and explicit
`invocation_overrides`, as in `schemas/config-request.schema.json` and
`tests/fixtures/config/literal-layers.json`. It is nonsecret literal data.
SDK records declarations; it neither resolves configuration nor runs task bodies.
The candidate builder includes a transient `configuration_requests` map keyed by
task path. Repeated decorated calls get separate entries for their actual paths.
`schemas/task-configuration-requests.schema.json` describes that map.

Native bridge removes this transient field before validating/sealing the closed
Definition. `flow-core::task_config::lower` calls the same pure CFG-1 resolver used
by passive `rflow config`, then installs each effective tagged map as the task's
ordinary `configuration`. Unknown/duplicate task paths, malformed layers, unknown
fields, incompatible types, unsupported schema keywords and forbidden invocation
overrides reject. A task cannot combine a layered request with an independently
nonempty literal `configuration`: this is `AMBIGUOUS_TASK_CONFIGURATION`, not an
extra undocumented precedence layer. Without a request, existing literal behavior
is unchanged.

The six layer labels and override allowlist are declarations bound to trusted
captured authoring source, not proof of separately registered/approved engine,
project or component configuration. `origin_authority` remains
`CALLER_SUPPLIED_NOT_REGISTERED`. This component does not discover project files,
read ambient configuration, approve operational defaults or fabricate source spans.

## Retained proof and execution

The grouped construction optionally retains `configuration_resolutions`:

```
task_path -> {request: original CFG-1 request, resolution: native resolver report}
```

Each report has effective tagged values, per-leaf origins and EXPLICIT/DEFAULTED/
ABSENT presence, an origin-free semantic identity payload and fingerprint. Engine
and component defaults are **explicit supplied layers** here. Missing fields have
no Value; null remains present. The [explicit schema-default extension](schema-default-lowering-candidate.md)
additionally lowers annotations at a declared defaults layer/origin. Without that
descriptor annotations remain unsupported; Python never applies them. The rest of
the portable constraint vocabulary remains ahead.

`Store::commit_construction` independently recomputes every proof with the narrow
pure core validator, checks equality to sealed task configuration, and commits
proof/Definition/SourceMap/outcome atomically. Every committed construction read
rechecks the proof. A changed origin/report, effective value or omitted proof on a
repeat cannot replace the original outcome. Public SOURCE run/compile/inspect
outcomes expose proofs only when present, through the existing read-only join.

The existing review/admission/permission path reconstructs configuration from the
immutable Definition. Decorated workers receive it through deeply read-only
TaskContext and `context_ref('configuration')`, not through a new resolver or
caller inspection DTO. Bound reference lists decode as lists; typed context freezes
lists as tuples. The observable contents are equal under that documented API
representation. SOURCE terminal replay and native passive inspect require neither
project source nor Python and retain the same proof.

Origin labels do not enter the **configuration** fingerprint. Full opaque Python
Definition identity also binds implementation/source bytes: editing declarations
can still change that identity. Tasks remain OPAQUE_NONCACHEABLE; this component
does not claim origin-insensitive computation reuse or external scope equivalence.

## Bounds and compatibility

Requests/proofs/candidate payloads have existing canonical document limits. Multiple
requests share `schema_work` conservatively by dividing the finite allowance among
them, not granting a fresh full allowance to every task. Existing IPC frame,
aggregate, source capture, transaction, read-window and product deadlines remain.
SDK source still fits at most four 4096-byte UTF-8 fragments. Its initial growth to
16452 bytes reproduced RESOURCE_LIMIT in both new and unchanged controls; shortening
docstrings fixed it without widening a limit.

Runtime/store now depend on owned pure flow-core, consistent with D01's narrow
validator direction. `qualification/candidates/task-config/workspace-inventory.json`
compares the actual prior qualified lock against unchanged external package,
checksum, feature and extracted-source inventory: 38 external packages, no advisory
clearance renewal. No new external dependency or unsafe code is introduced.

Store schema digest and SDK/environment/implementation/Definition bindings change
intentionally. Older candidate stores reject; there is no migration, fallback or
historical evidence reseal.

## Exercised boundary

`tools/tests/test_layered_config_worker.py` runs actual native commands, prepared
builders/workers and SQLite. Controls cover six-layer precedence/list replacement,
missing/defaulted-null semantics, forbidden overrides, hidden bad lower layers,
type coercion refusal, unsupported schema defaults, passive compile/history,
origin-free semantic fingerprints, changed effective values, missing task paths,
ambiguous literal configuration, repeated calls and no-source terminal replay.
Actual post-quiescence store proposal controls reject forged origins before any
Definition commit and proof omission after the first durable construction.

Remaining: schema default lowering/full portable constraints, automatic registered
layer selection, YAML/blueprint parity, broader scheduled/partitioned context,
qualified reuse/effects, supported profiles, independent review and release.
