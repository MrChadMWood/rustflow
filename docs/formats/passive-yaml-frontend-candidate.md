> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Passive native YAML/schema candidate

The delivered development CLI accepts:

```sh
target/debug/rflow validate-yaml FILE --profile profiles/candidates/builder-linux.json --candidate-profile --json
target/debug/rflow validate-schema FILE --profile profiles/candidates/builder-linux.json --candidate-profile --json
```

Both are static operations: no workspace, metadata writer, Python interpreter,
environment manager, implementation import, task execution or publication. The
first validates the explicitly proposed `YAML_STEPS_STRUCTURAL_CANDIDATE_1`
grammar documented by `qualification/candidates/yaml-typed-scalars/DOCUMENTS.md`.
It reports `normalized_definition: NOT_CREATED`. This is not frontend parity or
the completed LF-T010 compiler. The second accepts one YAML mapping containing
`schema`, `instance` and optional `required_validator_ids`, using the exact
portable vocabulary documented in that candidate's `PORTABLE_SCHEMA.md`, with
the product's [candidate-2 local reference rules](portable-schema-local-refs-candidate-2.md).

Pure `flow-frontends::validate` returns bounded tagged model-compatible data and
source scalar ranges. Unknown versions/fields, duplicate keys, tags, anchors,
aliases, merge keys, multiple documents, ambiguous scalars, remote refs, reference
cycles and unsupported schema assertions reject with stable codes. Required
validators remain NOT_RUN/UNRESOLVED and block apply; no callback is invoked.
Defaults stay annotations. The checked editor schema is exported as the string
`editor_schema_json`: parse that string as JSON when writing an editor schema.
This preserves numeric constants beyond u64 without changing the shared JSON
dependency feature graph or rounding them through a floating transport number.

## Native process boundary

On the current exploratory Linux host, the parent reads only explicitly selected
nonblocking/no-follow regular input/profile handles. It invokes the exact opened,
digest-checked existing unshare helper and the current native image pinned by an
inherited handle. A new user/network namespace denies ordinary external network
reachability. The native parser sets/readbacks hard RLIMIT_AS, RLIMIT_CPU and zero
core dump limits before admitting a body. The parent refuses insufficient inherited
hard limits; CPU requests not representable as whole seconds refuse instead of
being rounded up. RLIMIT_AS bounds address space, **not RSS or a cgroup**.

The parser arms parent-death SIGKILL and rechecks the parent before accepting bytes.
An absolute parent deadline covers handshake, input, response and observed exit.
Errors kill/reap before returning; success additionally requires clean exit and
socket EOF. The helper has no task/store/credential authority and spawns no further
process. This does not claim a hostile same-user sandbox or filesystem isolation.

Failure cleanup also observes private-channel EOF after actual kill/reap within
one shared force-reap window. Fixed-buffer draining uses only the unspent incoming
payload/framing allowance, including bytes consumed before a partial-read failure;
it receives no fresh response budget. A connection reset is not EOF: an actual
later zero-byte read is required. Missing EOF, excess unread bytes or an expired
cleanup window returns SHUTDOWN_UNRESOLVED. A complete response remains tentative
until helper exit; forced shutdown never accepts that response.

Single-input mode carries one document. Repeated --input uses one finite private
envelope of independent documents with shared invocation counters; see
[multi-input validation](frontend-multi-input-candidate.md). Input/output frames are admitted against
existing IPC frame/total and source/query caps; the output may be stricter than the
query cap. Work, nodes, key/scalar bytes, retained logical metadata and response
payload are finite. Schema validation receives only the smaller remaining work /
schema_work allowance. Failure always retains a fixed-size private same-image
ordinal. When admitted, a length-delimited diagnostic accompanies it; maximum
response framing is nine bytes and request/handshake/response overhead totals
eighteen bytes. Both are deducted before payload admission. A code-only failure
survives exhausted diagnostic capacity. Ordinals are neither persisted nor a
public compatibility format.

## Source-preserving failures

Machine validation errors keep `data: null` and the original error/category/exit
code. Optional `error.details` binds the parent's exact consumed-byte SHA256 and
operator-supplied source path **display label**, plus available field/schema/
instance pointers and diagnostic/location status. It is not a retained source
snapshot, SourceMapRecord, filesystem snapshot or normalized model identity.
Non-UTF-8 path labels use the native lossy display conversion; bytes are identified
by digest, not that label. No source path crosses into the parser helper.

`error.source_spans` contains at most two passive diagnostic spans with roles
ERROR/FIRST_DEFINITION or SCHEMA/INSTANCE, original zero-based half-open UTF-8 byte
offsets and one-based parser line/Unicode-column coordinates (leading encoding BOM
excluded from column counting). Duplicate keys retain both actual lexical ranges.
Schema errors retain the constraint and instance origins when work remains.
KEY_ANCHOR identifies an actual declaration key, not a container lexical range;
POINT_ONLY has no invented end. A missing/unconstructed field pointer is null and
missing tokens have no span. Blueprint expansion chains remain unimplemented.

Coordinate conversion and tree searches spend only remaining work; they do not
receive a fresh parsing/schema allowance. The parent validates code/geometry and
waits for helper exit/EOF before accepting the diagnostic. Exact serialized detail
size is counted with a bounded nonallocating sink before terminal emission. If
diagnostic capacity is insufficient, `DIAGNOSTIC_RESOURCE_LIMIT` explicitly records
that gap; the original failure survives with no fabricated locations. Essential
fixed error-envelope fields are independent of the optional diagnostic payload
budget. Human-mode validation failures render the structured diagnostic on stderr.

The selected patched parser is modified external code with all original licenses
under `third_party/saphyr-parser`; policy/provenance/archive/exact-diff verification
is mandatory. Current product graph inventory is
`qualification/candidates/frontend-product/workspace-inventory-v2.json`.
Earlier task inventories and receipts retain their original scope.

## Remaining qualification

Public failures now preserve available scalar/field/constraint/instance origins.
Full normalized model/implementation binding, NFC/parity, expansion sites and
cross-path aggregate qualification remain open. Bounded public multi-input and
syscall/canary controls now have current-host evidence. Native
parent/helper-loss controls now cover the current host/profile under a bounded
own-process observer; they do not qualify other platforms or host failure. Logical
node charges do not prove every upstream allocator
scratch allocation. Scoped tests and process/readback observations are progress,
not full Q08/Q09, platform/support, independent review or release acceptance.
