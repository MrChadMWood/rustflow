> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Prepared module layout identity v2 — explicit candidate

This successor addresses LF-T011/LF-T013's callable comment/line-offset vector.
It does not revise `PYTHON_PREPARED_MODULE_CLOSURE_V1`, enable reuse, qualify Q11,
or activate a new default. The exact source archive is still execution authority.

## Selection and interpretation

`prepare(..., callable_layout_binding=True)` and `prepare_yaml` with the same
keyword request native eligibility using `# rustflow-semantic-module-layout/2`.
The keyword is strictly Boolean, defaults to false, and takes precedence over
the older `semantic_code_binding` request. Existing calls retain V1 meaning.
Use `Initializer::prepare_module_layout_v2(...).finish()` for a **fresh** store.
The required contract is `prepared-module-layout-identity:1`, in addition to the
retained `prepared-module-identity:1`. Existing workspaces are not upgraded.

Only the existing native finite subset is eligible: flat captured task modules,
one SDK task import, ordinary task decorators, literal defaults, simple parameters
and a single return containing parameters/literals and arithmetic. The Python
entry must be declarative, or the exact data-only YAML lowering template.
Unsupported declarations retain the explicit opaque legacy descriptor; they do
not acquire layout equivalence. An alleged V2 descriptor cannot fall back.

The declared equivalence ignores comments, empty lines and spaces **between
tokens**. It preserves indentation, statement order, names, operator and literal
spellings, including every documentation string. It is intentionally narrower
than Python AST equivalence: changing quote style is not promised equivalent.
Strings remain observable values, not comments. Constants/defaults and operators
must distinguish identity. This is not an arithmetic optimizer.

Source coordinates and traceback locations remain exact diagnostic provenance,
not computation identity. The finite subset has no user source-coordinate
introspection: attribute access, body calls, helper imports, mutable globals,
closures, lambdas, annotations, custom decorators and dynamic code are ineligible.
Such ordinary prepared projects can still execute with conservative exact binding
and noncacheable behavior. No general claim about arbitrary Python is made.

## Canonical payload and environment

The descriptor has exactly `kind`, `version`, `interpreter_identity`,
`closure_digest` and `callables`. Kind is `PYTHON_PREPARED_MODULE_LAYOUT_V2`;
version is the JSON integer 2. Membership is the same complete native-derived
sorted module/member set as V1. The ordinary fingerprint domain is unchanged.

The closure digest hashes the canonical object:

```
{schema_version: 2, python: <validated prepared interpreter>, modules: [
  {name: <module>, package: 0, lines: [[<indent>, [<token spellings>...]], ...]}
]}
```

Nonempty physical lines retain order. Every token spelling is a string; quoted
strings include their complete source spelling. Exact archive bytes and exact
module digests remain in the authenticated captured prepared manifest. They are
not mislabelled as semantic file digests.

V2 Environment dependency files instead name one
`prepared:semantic-module-layout-v2` canonical representation with role
`PREPARED_PYTHON_SEMANTIC_CLOSURE_V2`, its byte digest and canonical byte count.
Preparation records `prepared_module_layout_v2_digest` in the existing typed map.
Interpreter, ABI, native bootstrap/SDK inputs and platform remain exact. The
Environment describes semantic execution inputs, while SourceSnapshot authenticates
the exact execution representation. Both must be checked before permission.

## Errors, compatibility and operation

Malformed or changed alleged descriptors fail `IMPLEMENTATION_BINDING_MISMATCH`.
Missing capability fails `UNSUPPORTED_STORE_CONTRACT`; public Environment
registration and retained Environment reads must enforce the same fence as
SOURCE construction. Existing immutable records and V1 readers remain unchanged.
A reader predating V2 must reject the new required contract, without rewriting
the header or SQL history. Passive inspection never imports project code.

For troubleshooting, retain the full native Definition, descriptor, Environment,
SourceSnapshot and source map. Equal semantic IDs do not imply equal source maps
or source captures. Restore/inspection must use a reader supporting the declared
contract; backup restoration remains inactive. Never strip a required contract to
make an older reader accept a successor store.

All tasks remain `OPAQUE_NONCACHEABLE`, with unchanged effect contracts and
permission sequencing. A layout match is neither a cache eligibility assertion
nor permission to resolve an ambient callable or install dependencies.

## Finite resource admission

No parser/profile/dependency limit is increased. For a retained wrapper of `S`
UTF-8 bytes, V2 verification reserves `32*S + 512` work units before derivation.
Store construction admission, historical reads and worker preparation debit this
conservative allowance from their existing operation before a new derivation,
which also checks the existing deadline. A completed immutable proof may be shared
by historical reading and worker preparation **within that same operation**, using
the existing read-operation memo. Its key binds the authenticated SourceSnapshot
and the actual descriptor's native canonical fingerprint. Encoding/hashing that
key remains charged, with pre-growth encoding/sorting memory admission. Failed
proofs are not retained; capability checks, physical captured-byte authentication,
environment selection and execution permission are never memoized or skipped.
This is not result reuse and does not survive the operation. V1 does not acquire
this new debit, and a non-V2 source takes
the unchanged exact Environment path without invoking the V2 recognizer.

After exact prepared-manifest admission and before member/projection growth,
let `N` be the sum of module source bytes, `M` the module count, and `E` the entry
bytes. The complete closure requires at most `8*N + 16*M + E + 32` admitted node
units and `16*N + 128*M + 128` canonical bytes. The finite grammar bounds token
count, nonempty line count and total copied spelling length by source bytes;
literal spelling is retained, not expanded or evaluated. This covers all modules
together, not a fresh allowance per module. Existing manifest limits separately
bound archive decoding and exact-source retention. Larger explicit V2 requests
may therefore refuse `RESOURCE_LIMIT` even when opaque exact preparation fits;
retry with conservative exact binding rather than increasing a retained limit.

These are conservative admission bounds, not a claim of exact event accounting
or a measured full-release resource qualification. Original unrelated aggregate
resource holds remain unchanged.

## R1 correction: source encoding declarations exact-bind

Encoding declarations are byte-decoder inputs, not erasable comments. Unicode
compilation/tokenization alone does not describe how zipimport decodes the exact
authenticated archive bytes. For example, UTF-8 bytes spelling `return 'é'` yield
different strings under first-line `coding: utf-8` and `coding: latin-1` comments.

V2 therefore excludes a module before lexical erasure whenever a physical comment
line contains the case-sensitive substring `coding:` or `coding=`. Prefix spaces,
tabs, form feeds and a Unicode BOM are conservatively recognized; CR, LF and CRLF
boundaries are handled. This deliberately excludes cookie-like comments on **any**
line, including line offsets beyond Python's executable first/second-line cookie
window and comments without a valid codec name. This is safe additional exact
binding, not a new decoding policy. Ordinary non-cookie comments and spacing,
uppercase `CODING:` and `coding :` (which Python does not recognize as cookies),
and supported cookie-free Unicode literals retain their ordinary V2 behavior.

An explicit V2 request with an excluded module follows the existing exact
`PYTHON_PREPARED_AST_V1` fallback and stays opaque/noncacheable. V1-only and default
preparation retain their existing exact interpretations. No archive, module bytes,
cookie, SourceSnapshot, source map or zipimport behavior is rewritten. An alleged
V2 descriptor for such captured bytes fails `IMPLEMENTATION_BINDING_MISMATCH` in
native validation; the worker independently rejects it with its normal protocol
refusal before AST/token normalization or project task execution. The borrowed
native scan consumes the existing inherited verification work envelope without
renewing a module budget or allocating proportional scratch.

Previously produced unsafe V2 cookie records are not migrated or silently retagged:
the repaired reader refuses their alleged V2 binding. Preserve them as historical
evidence, then explicitly reprepare/reconstruct with exact binding. Do not remove
required capabilities, edit stored identities or change the loader to regain
execution. Existing BOM/source syntax refusals are unchanged; this repair does
not expand the prepared source decoder or promise arbitrary Python equivalence.
