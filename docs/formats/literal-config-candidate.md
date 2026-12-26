> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Literal CFG-1 resolver candidate — LF-T009

`flow-core::config::resolve` is a pure, bounded literal-configuration operation.
The public candidate command is `rflow config FILE --profile PROFILE
--candidate-profile --json`. It opens only the explicit regular request/profile
files, imports no Python, acquires no metadata owner and creates no workspace.

For a value-free operator view, add `--explain` (with or without `--json`).
It reports each leaf's escaped path, presence, whether it is null, absent or
present, and the winning layer; it omits values, source labels, source pointers
and the fingerprint. With `--json` the explanation is in `data.text` rather
than the ordinary resolution data. Without `--explain`, existing output is
unchanged and includes values and fingerprints: do not use it for secrets.
Paths are caller-supplied schema metadata and are displayed, so do not put
credentials or secret values in field names. Origins are caller assertions, not
proof of source authority. The explanation resolves only the explicit request;
it does not extract configuration from a project or resolve secret references.
The explanation text is constructed within the smaller of `query_bytes` and
`metadata_document_bytes`. The complete successful stdout, including JSON
envelope and escaping when selected and the final newline in either mode, must
also fit `query_bytes`. Excess produces `RESOURCE_LIMIT` (exit 8), without a
partial success. The essential error diagnostic is not subject to that cap.

The request is documented by `schemas/config-request.schema.json`; a runnable
input is `tests/fixtures/config/literal-layers.json`. There are exactly six explicit
layers in order: engine, component, project, dag, task, invocation. Each has a
caller-supplied source label, logical source JSON pointer and tagged-Value map.
These labels/pointers explain origin; they do not prove registered source authority.

## Resolution

* Engine/component values are supplied defaults (DEFAULTED); project/DAG/task and
  allowed invocation values are EXPLICIT. A missing optional field is ABSENT,
  has no `value` member, and does not enter the effective map. Explicit/defaulted
  tagged null is a present value, never an absence alias.
* Scalars and complete lists replace. Two schema-defined maps recursively merge;
  an empty map patch does not erase existing children. An explicitly nullable
  map can be replaced by tagged null, dropping obsolete descendant origins.
* Every supplied layer is type/field checked before merge, so a later layer cannot
  hide unknown fields or incompatible lower data. Required properties are checked
  on the final merged tree, permitting valid partial objects across layers.
* Invocation override pointers must name declared schema nodes. A pointer grants
  its exact subtree by JSON-pointer segments, not a textual prefix. Empty root
  permission explicitly grants the declared root. Atomic/list/empty-map assignments
  require permission even if they repeat a lower value. Unknown policy paths reject.
* Logical data keys are preserved exactly. RFC6901 `~0`/`~1` escaping is used for
  origins/paths, and malformed escapes reject. There is no string interpolation,
  eval, secret fetch, context lookup or inferred reference parsing.

The output includes effective tagged data, per-leaf origins/presence and a semantic
`fingerprint_id`. Empty maps are represented as effective leaves; missing schema
nodes are ABSENT records. Lists are atomic configuration leaves. Identity inputs
contain effective values and conservative presence distinctions, excluding all
origin source labels/pointers. This is a configuration semantic digest, not a
computation-cache/reuse authorization.

## Deliberately finite schema profile

This first component accepts declared JSON-compatible logical types, explicit
nullable unions, closed `properties` maps, `required` membership and homogeneous
array `items`; string title/description and the exact 2020-12 schema URI are
annotations. Native tagged integers/f64 bits are retained without coercion.
Byte Values and open/opaque maps are not part of this JSON-compatible candidate.

Full portable schema qualification remains ahead. Enum/const, bounds, combiners
and references explicitly reject. The four-member request continues rejecting
`default` annotations. The explicit [schema-default lowering extension](schema-default-lowering-candidate.md)
accepts a caller-declared `schema_defaults` origin and engine/component layer,
lowering annotations before that layer's supplied values instead of mutating
instances during validation. The outer editor schema is structural navigation,
not a replacement for native tagged-value, origin or override checks.

Caller-supplied model limits bound the entire input/output, depth/nodes/integers;
the profile's schema_work bounds semantic visits. Intermediate origin/value copies
are charged against the byte budget before insertion. Excessive work or bytes give
RESOURCE_LIMIT, not truncated settings. Physical RSS/CPU enforcement is not qualified.

## Integration and provenance

The owned `flow-core` crate depends only on flow-model and existing serde_json;
it has no I/O/process/store dependencies and forbids unsafe Rust. Cargo resolved
the real owned package/edge. `tools/rebind_owned_inventory.py` checked the actual
prior checkpoint Cargo.lock, exact unchanged external lock entries, all extracted
sources/archives/features and policy before creating
`qualification/candidates/config-core/workspace-inventory.json`. The old inventory
and its advisory observation date are retained; no new advisory clearance or
external acquisition is claimed.
The native CLI/help addition also produces a new startup-v4 reference definition
and draft performance-v12 binding; older versions are preserved, approval is still
null and no timing/performance qualification is inferred.

`tools/tests/test_config_cli.py` exercises the real binary for precedence,
replacement/merge, origins, null/absence/defaults, required fields, type/field/policy
rejection, pointers, identity projection and resource limits. Typed binding phases,
runtime context/secret resolver, effective-configuration persistence, common worker
consumption and full JSON Schema/frontend parity remain ahead. This is partial
LF-T009 progress, not task exit or whole joined acceptance/release qualification.
