> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Prepared module identity v1 — opt-in candidate

V1 remains exact-closure identity. The separately requested
[layout-v2 candidate](prepared-module-layout-v2-candidate.md) addresses the finite
callable-layout vector without changing V1 descriptors or saved hashes.

Consumer: LF-T013 ordinary prepared Python/YAML tasks with identical exact
dependency closure and native environment. Existing task/SDK code cannot repair
this alone: native normalization binds code references, Store persists them, and
workers independently authenticate retained source before execution.

## Selection and wire grammar

`prepare(..., semantic_code_binding=True)` and `prepare_yaml` with the same
keyword place `# rustflow-semantic-module-identity/1` immediately after the exact
prepared manifest line. The option must be a Python bool; default is false.
This requests native checking, never asserts purity. Unsupported syntax selects
the unchanged legacy `PYTHON_PREPARED_AST_V1` / V2 descriptor and NONCACHEABLE mode.

The new fingerprint payload has exactly these fields:

| Field | Type and meaning |
|---|---|
| `kind` | literal `PYTHON_PREPARED_MODULE_CLOSURE_V1` |
| `version` | integer 1, never bool/null/string |
| `interpreter_identity` | actual selected native Environment interpreter identity |
| `closure_digest` | `sha256:` plus lowercase SHA-256 of D03 canonical validated prepared manifest |
| `callables` | complete deterministic array of `{module, qualname}` members; qualname ends `.__wrapped__` |

The ordinary `fingerprint` domain hashes the complete descriptor. Exact manifest
bytes represented by its canonical value include every module source/digest,
archive byte/digest and prepared interpreter description. Every admitted task's
qualified callable must be in the native-derived membership. No Python-supplied
closure digest or purity callback is trusted. Unknown fields, missing fields,
wrong versions, changed closure or forged membership fail equality with the
native rederivation; environment interpreter binding is checked separately.

## Finite syntax and conservative fallback

Only prepared v1 without distributions/resources/extensions or package modules
qualifies. Flat modules may have a single-line docstring/comments, then exactly
`from flow_sdk import task`, and distinct `@task` functions. Functions have simple
parameters, optional literal defaults, and one indented return expression of
parameters/literals joined by `+`, `-`, or `*`. Attribute/subscript/global access,
calls in bodies/defaults, annotations, custom decorators and other imports are
outside this subset. It does not claim arithmetic equivalence or purity/reuse.

Python entry syntax imports SDK DAG and qualified checked functions, enters one
DAG context, and declares calls with literals/prior outputs. Names cannot rebind
imports or the graph. The alternate entry is exactly SDK's data-only YAML
lowering template, with original YAML and JSON represented as Python string
literals. No expression can replace those literals. Resources/registries and
arbitrary builder functions are ineligible. The recognizer does not execute or
invoke Python. Source-byte and token limits are finite; unsupported syntax
retains existing dynamic Python behavior rather than introducing a rejection.

## Authority and compatibility

`Initializer::prepare_module_identity_v1(...).finish()` explicitly creates a new
candidate store declaring required contract `prepared-module-identity:1`.
Ordinary `Initializer::prepare`, `initialize` and CLI `flow init` keep the prior
manifest. There is no default activation. The new initializer uses the same
durable initialization/intent-collision pipeline; it cannot upgrade an existing
store. Preparation opt-in is also required and never enables caching. Legacy
store manifests remain readable and cannot accept successor construction records;
old readers refuse the new required contract. Old descriptor meanings and old
saved records are unchanged; no migration, reseal or new identity domain exists.
Standalone archive's legacy-only portable fingerprint reader remains legacy-only.

Runtime selects the descriptor before project execution from exact native capture,
and requires the verified builder's CODE_IDENTITY to match it. Existing core
normalization still binds all implementation/source and code-reference fields.
Store admission and historical reads rederive from retained source and require
the capability. Native worker preparation repeats retained-byte/membership checks
before permission; Python independently hashes the descriptor, manifest and module
bytes, then existing prepared loader and callable-origin proofs apply. Policy,
configuration, input/effect subjects and permission sequencing are unchanged.

SourceSnapshots, maps, SDK/worker bytes, exact prepared environments and registry
locks are not removed from their proofs. Full Definition hashing is unchanged.
Changed exact module layout may change Environment identity; whole-Definition
layout equality remains outside this candidate's three same-environment promises.
No cache, public freeze, Q07/Q11, release or independent approval is claimed.

The generic existing fingerprint payload schema needs no new record envelope
fields. This document specifies the successor descriptor grammar; the inherited
records.schema/provenance mismatch is not repaired or resealed here.
