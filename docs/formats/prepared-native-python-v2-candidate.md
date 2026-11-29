> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Prepared native Python /2 — Linux/CPython candidate

This extends the existing explicit prepared-project route for ordinary native
dependencies. It adds no executor, scheduler, writer, ambient environment lookup
or runtime installer. Pure prepared `/1` remains supported unchanged. Original
RF-A06 closure and support/profile/release qualification are separate decisions.

Original RF-A06 is independently SATISFIED at the recorded prepared-Linux/x86-64,
4 KiB-page, CPython3.13.15 development scope; see the
[original-criterion review](../../qualification/reviews/LF-T008/prepared-native-review.md)
and [final source-bound packet](../../qualification/progress/LF-T011/prepared-native-final-v3/receipt.json).
The broader support/profile/release limits below remain.

## Explicit preparation and admission

`python -m flow_sdk.prepare --native-extensions ...` accepts already local,
hash-declared compatible wheels through the existing offline/no-index uv target
installation. The flag is required; the default still refuses native wheels.
Explicit uv preparation is a separate authorized operation and may probe its
selected interpreter/environment. It is not a promise of arbitrary-code isolation
for that explicitly invoked external tool. Finite native execution never invokes
uv or activates site-packages, `.pth`, sitecustomize or PYTHONPATH.

Native closures use prefix `# rustflow-prepared-python/2` and schema_version 2.
The `/1` fields remain, with `python.platform: linux-x86_64` and a nonempty
`extensions` list of exact `{name,path,digest}` declarations. Each extension must
have a matching resource member/digest and ABI-derived exact filename. Names are
unique across Python/native members; existing Python-parent/reserved-name rules
apply. Task implementations remain ordinary declared Python functions.

Native and Python modules share the existing 128-member allowance. Resources
retain the existing 128 count limit, complete retained source the hard 1 MiB cap,
and selected source/memory limits remain authoritative. This encoding duplicates
retained bytes in manifest/archive for explicit membership proof; larger native
packages may not fit and must refuse. No cap/default increase is implied.

The native model validates declaration shape, safe exact paths, aggregate counts,
member digests and descriptor demand. The Python loader independently validates
interpreter/version/ABI/platform, compiles Python members, compares exact sealed
archive membership and inspects ELF bytes before loading. This is not native
controller ELF validation or proof that arbitrary native code is safe.

## Narrow loading subset and authorization

Initial support is ELF64 little-endian x86-64 CPython dependency modules with
4 KiB-aligned, disjoint page-rounded PT_LOAD memory ranges and the
ordinary exported initializer. The loader verifies bounded program/section tables,
PT_LOAD mappings, PT_DYNAMIC correspondence, and runtime string/symbol references.
DT_NEEDED is limited to platform libc/libpthread/libm/libdl/librt; RPATH/RUNPATH,
audit/config/filter/auxiliary loading forms and bundled sibling-library lookup
are unsupported. This is not a general ELF dependency resolver or sandbox.
The prepared interpreter/platform runtime libraries remain qualified inputs.

Only exact declared module names use the closed finder, backed by Python's
standard ExtensionFileLoader. All manifest/archive checks precede finder
installation. Loader creation/initialization may execute ELF code; the existing
BUILD/task permission boundary therefore precedes module creation, not merely
`exec_module`. Trusted ordinary Python/native code is not contained against its
controller; credential-result policies and diagnostic suppression remain separate.

Native backing bytes are copied into CLOEXEC anonymous memfds and sealed against
write/growth/shrink/seal changes before the standard loader receives a `/proc`
descriptor path. Digests are rechecked. No files are installed/materialized into
the host filesystem at execution. The native controller preadmits worst-case
declared backing count within framework-owned live_descriptors, including the
builder's optional candidate slot. This is not an OS-wide descriptor ceiling on
arbitrary trusted code and makes no hard memory claim.

## Lifetime and reader semantics

There is one native closure per fresh builder/task process. Repeated imports
within that installation share the same module/backing; different image
replacement is refused. Complete installation reentry after loading is not an
idempotent API. Loaded/attempted-load backing descriptors remain until process
exit because CPython/dlopen caches do not provide reliable unload semantics.
Failed loading cannot allocate another backing for the same declaration. Context
exit removes its finder/archive path but does not promise native unload. Kernel
exit, including forced exit, reclaims these owned descriptors.

Native bytes bind the retained manifest/archive, source semantic identity
PYTHON_PREPARED_AST_V2 and environment preparation identity. Inspection includes
PREPARED_NATIVE_EXTENSION digest/size/role. Credentials and credential fingerprints
remain absent from provenance. Required workspace semantic `prepared-python:2`
explicitly fences older readers. SQL/portable record lf/1 and workspace lf/2
formats are unchanged; no migration, silent reinterpretation or old-store reseal
is provided. Matched readers work; crossed semantics refuse without mutation.

## A06 witness scope

The representative dependency is genuine MarkupSafe 3.0.3 CPython3.13/x86-64.
Its 44,048-byte `_speedups` binary is retained in a labelled derivative wheel,
reconstructed deterministically from exact RECORD-verified local expanded-wheel
files including original metadata/license. It is not represented as the upstream
wheel ZIP, a new production dependency pin or redistribution clearance.

To run the historical `PreparedNative` tests, set both
`RUSTFLOW_PREPARED_NATIVE_WHEEL` and `RUSTFLOW_PREPARED_NATIVE_PROVENANCE` to
local files you are authorized to use. The wheel must retain the filename
`markupsafe-3.0.3-cp313-cp313-manylinux_2_17_x86_64.whl` and SHA-256
`d8d45dcce026b21af800228fed75a595d6a28c1cf150eea32d463f0e676b4899`.
Use the original `provenance.json` bytes (SHA-256
`89b4338160b4593d659401d4f7938c997d0d537dc6c6faacbf10b7479fc25981`,
classification `LOCAL_DERIVATIVE_WHEEL_NOT_ORIGINAL_UPSTREAM_ZIP`). Its
embedded historical source and wheel paths are evidence, not lookup paths.
The tests do not discover, reconstruct or download the pair.

The graph recorder's `--historical-replay --prepared-native --input-scopes`
recipe runs the suite on private copies of the validated bytes and records the
selected paths and validated digests. Changed or missing caller inputs at the
final check leave a failed receipt and command logs, not a new fixture identity.
Supplying the pair does not provision the recorder's other historical inputs
or qualify the replay on a different runtime.

Useful native execution must directly call `_speedups`, check a builtin function,
standard loader and sealed backing, and additionally verify the public escape
result. MarkupSafe's Python fallback cannot satisfy this positive. Witnesses cover
explicit offline clean dependency installation, relocated prepared source and
interpreter alias, removed package/project inputs, ambient-hook negative controls,
no mapping before task permission, normal/forced death, failed-load/reentry and
descriptor boundaries, malformed declarations/runtime ELF tags, `/1` compatibility,
reader pairing and passive inspection/original replay. This is a candidate on the
prepared Linux target, not a general package catalogue or release qualification.
