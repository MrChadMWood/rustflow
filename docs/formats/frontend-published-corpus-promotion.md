> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Published frontend corpus promotion

`tests/fixtures/yaml/public-conformance-v1.json` is a create-only export of five
existing independent oracle modules. Exact module hashes and fixture SHA256 bind
125 scalar, 20 typed-document, 88 schema, 35 structural/tree and 40 lexical cases.
The original candidate/archive/receipt bytes are unchanged. This fixture is not
runtime qualification by itself; current public commands must actually execute.

`public-scalars-v1.json` separately contains the same 125 raw scalar expectations,
bound to that manifest. It avoids asking the product's ordinary serde_json feature
set to decode unrelated 400-digit JSON numeric fixture values. It does not change
serde features, reinterpret numbers as floats, or waive the native scalar oracle.
The product Rust integration test exercises normalize with original per-scalar
work/retention/digit budgets, comparing exact tags/integers/IEEE bits/UTF-8 bytes.

## Public adaptation is explicit

Workflow fixtures run unchanged. Arbitrary scalar/data mappings are embedded under
the real candidate workflow's parameters field, not enabled by a test-only parser
mode or a structural-validation bypass. The tiny wrapper supplies version/dag/empty
steps and two indentation bytes per physical line. BOM/directive signatures remain
at document start. Original expected values remain independent. Lexical offsets are
translated with a deterministic original-byte map, including CR/CRLF, indentation,
implicit/null/empty/block/chomping and UTF-8/Unicode columns. Root wrapper locations
are excluded; only the adapted original mapping's scalar geometry is compared.

The recorded adapted input hash/size, family/name, source-bound adapter and original
fixture hash make this reproducible. These are assertions on adapted public input,
not a claim that a standalone unversioned data mapping is a valid workflow or that
a normalized Definition exists. Schema requests use original JSON/YAML-compatible
bytes directly. Their typed instances must remain unchanged; independent eligible
Draft202012Validator assertions and exported-schema revalidation still apply.

Resource fixtures use explicit **decreasing** overrides of the existing profile.
Integer/response/whole-parser/schema/retained caps map to their actual product field;
profile coherence may make an earlier gate stricter. Scalar leaf-byte fixtures map
to decoded-scalar capacity plus the known fixed wrapper overhead. This public
admission is not falsely equated to the isolated function's leaf-only allocation
phase: the separate product Rust corpus retains those exact original leaf budgets.
No numeric/default/IPC/hard limit is raised to obtain a PASS.

The one recorded oracle update is explicit: the former unsupported percent-fragment
case is now valid under the independently verified product candidate-2 contract.
Its original expectation is retained alongside the product expectation/authority.
No other unsupported/error case is silently relabeled.

## Retained mismatch and exact correction

The first promotion run failed in fixture transport and at the 400-digit integer /
finite-float comparison. The scalar-only fixture resolves the transport limitation
without changing the original fixture or dependency features. The numeric path now
uses the exact binary64 bound: every finite float magnitude is < 2^1024 < 10^309.
A canonical integer with >309 decimal digits dominates any finite float in
magnitude. This sign-correct shortcut charges integer scan work, allocates no huge
dyadic buffer and does not parse the integer as f64. Exhausted work/nonfinite
operands still refuse. The independent authored numeric assertion reaches its
original gate under the unchanged native profile.

All current source/profile/build/process/cleanup bindings remain required. The full
corpus is not automatically a ptrace/RSS/no-attempt campaign for every case; existing
real lifecycle/access lanes retain their distinct scope. Whole Q08/Q09, full model /
NFC/parity/expansion, clean exact task exit/independent review, supported distribution
and release qualification remain separate obligations.
