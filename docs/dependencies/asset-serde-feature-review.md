> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Typed asset serde feature delta — internal candidate

LF-DX006 enables `serde/derive` in `crates/flow-model/Cargo.toml` for the
closed, typed asset/reference records. This is implementing-agent input review,
not independent product review or release/legal clearance.

Compared with qualified G1 checkpoint
`584a12b11331baabfb9f8e54b4acdeef06676220`, Cargo.lock adds only serde's
`serde_derive` dependency edge. No version, package checksum or source pin changes.
The 42-package set already contains serde_derive and its proc-macro dependencies.
The fresh inventory records serde 1.0.229 features `default`, `derive`,
`serde_derive`, `std`; previously only `default`, `std` were enabled.

Inspected locked `serde-1.0.229/Cargo.toml:65–84`: `derive` enables the optional
serde_derive dependency, while core remains the exact 1.0.229 with `result`.
Inspected `serde_derive-1.0.229/src/lib.rs:113–127`: the Serialize/Deserialize
procedural entry points parse DeriveInput and expand generated implementations,
returning compiler errors for expansion failures. This executes compiler-side
macro code on the new Rust declarations. It adds no provider/runtime executor.
The generated implementations are not themselves validation authority: the model
checks whole-value limits before decoding, closed fields/variants, exact
decode/encode equality (including nullable members), domain references and native
semantic invariants before hashing. The store independently checks registration
and actual completed-execution provenance. Malformed input and canonical identity
controls exercise these boundaries.

`qualification/candidates/sdk-bundle/workspace-inventory-assets-v2.json` is a new
collection, not a rebind of G1's advisory claims. On 2026-10-20 its actual OSV
query returned no findings for all 42 exact upstream versions, with no request
error. It includes the separately classified local parser delta, unchanged
archive/license/build-script observations, and current lock digest
`16408352972614445289f75d0d6c27f29ab3079ad85427ff3f8e032c0c584b9a`.
The existing `tools/dependencies.py check` passed actual extracted-source,
archive, enabled-feature and policy verification with zero errors. The earlier
inventory and qualified G1 evidence remain untouched. Neither OSV nor the lexical
unsafe inventory establishes absence of bugs or redistribution permission.
