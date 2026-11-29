> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Prepared ordinary Python projects — G1 candidate

LF-T008/011 and LF-DX005/026 under RF-SDK-FIRST-002. This is a finite prepared
Linux/Python 3.13 pure-Python closure, not a package manager or a provider API.

## User journey

Maintain a normal entry module and local task/package modules. Obtain declared
wheels using established tooling during explicit preparation. Supply local wheel
paths and their expected SHA256 values; no source distributions or online
resolution are allowed in this preparation command:

```sh
PYTHONPATH=python .venv-dev/bin/python -m flow_sdk.prepare \
  --entry project/main.py \
  --module project_tasks project/project_tasks.py \
  --resolved-wheels \
  --dependency-wheel wheels/dependency-1.0-py3-none-any.whl EXPECTED_SHA256 \
  --out prepared-workflow.py
```

By default the helper uses uv for offline, no-index, hash-required, binary-only
selection into an owned temporary target. Every transitive required distribution
must be explicitly available in that hashed input set.

If another tool has already resolved the complete wheel set for this interpreter,
pass `--resolved-wheels` (or `resolved_wheels=True` to `prepare` or `prepare_yaml`)
and repeat `--dependency-wheel PATH SHA256` for each selected wheel, including
transitive dependencies. This path reads the wheels directly; it invokes no
installer, resolver or package code. The caller is responsible for selecting
compatible versions, `Requires-Python`, markers and extras, and for including all
required distributions; the retained metadata is not used to solve or recheck
those decisions. For wheels in the shared role—copying admitted Python modules,
native images, resources and metadata without installer-generated files—both
routes produce the same artifact from the same retained paths, bytes and wheel
identities. Direct preparation refuses `console_scripts` and `gui_scripts`
entry-point groups rather than omitting wrappers that uv generates. Use the uv
route when relying on that preparation behavior; this does not grant native
execution of installed command wrappers.

Direct preparation checks wheel filenames/tags, distribution metadata, member
paths and `RECORD` hashes against the local wheels. It admits the supported
platform-independent Python tags and exact CPython/Linux x86-64 native tags in
the existing native-extension candidate. It retains root and `.data/purelib`
or `.data/platlib` files under the existing artifact rules, not scripts, headers,
or arbitrary installation data. It accepts single-disk, seekable ZIP32 with
stored or deflated entries, matching central and local headers, and no data
descriptors. It rejects file/directory conflicts before and after placement.
Direct inputs are bounded to 128 wheels, 1,024 ZIP entries, and 1 MiB each of
archive and measured expanded bytes across the set. Each ASCII member name is
limited to 1,024 bytes and 64 path components. Existing artifact bounds still
apply. No route installs at runtime or searches ambient packages.

The output is created exclusively after validation; existing output is not
overwritten. Required local modules/packages are explicit. For packages, declare
their `__init__.py` and retained children, or supply a normally built project
wheel. Missing parents, namespace-package assumptions, reserved module roots,
collisions, syntax failures and wrong/missing wheel artifacts refuse preparation.
Preparation records the executing Python implementation/version/ABI. A mismatched
runtime refuses before construction. Wheel metadata is read from the same bytes
whose hash was checked.

The native CLI requires `--trust-project --prepared-project` for this artifact;
the thin SDK client's run/compile request supports `prepared_project=True`.
Credential grants and `--trusted-python-results` remain independent choices.
An imported ordinary task needs no provider implementation. Native permission,
output validation and the same fenced acceptance writer still govern execution.
The opt-in `profiles/candidates/prepared-python-linux.json` selects the bounded
1 MiB source candidate. It retains every other builder-profile bound and remains
CANDIDATE_UNQUALIFIED for full support/release; G1 evidence is separately scoped.
Existing plain construction-backed callables can also load their retained closure
through the native task interface. SDK delivery for loading is independent of
SDK-decorated output reporting: plain callables retain their existing void/
no-managed-output semantics. The public workflow run path remains SDK-authoring
based; this does not silently widen its supported contract.

## Closure and identity

The UTF-8 artifact has two leading comment lines containing a closed JSON
manifest, then the unchanged entry text. Docstrings and future imports retain
their ordinary meaning. Manifest source strings use JSON decoding consistently
in Rust/Python, including non-BMP text. Local/wheel Python sources retain exact
UTF-8 bytes; the format is not an original-file source-map equivalence claim.

The manifest carries module names, package status, per-module digests, declared
distribution name/version/wheel digest, retained resources/metadata and a
deterministic stored ZIP archive. Native code validates bounded manifest/source
and archive identities; the trusted worker verifies every archive member against
the manifest and compiles every module before importing any user code. No
unadvertised archive entries, bytecode, path traversal or runtime site hooks are
accepted. Standard zipimport and importlib.metadata serve the retained closure.

The complete artifact is captured by existing immutable source storage. Prepared
code uses `PYTHON_PREPARED_AST_V1`: the AST digest also binds the retained manifest,
so dependency/module/resource changes cannot disappear into comment-only AST
identity. Legacy `PYTHON_AST_V1` behavior is unchanged. The environment records
virtual module dependencies and a complete preparation digest. It remains
OPAQUE_NONCACHEABLE; this does not certify whole-interpreter hermeticity or grant
new reuse authority. Accepted source-command replay uses committed facts rather
than recapturing changed inputs; a new invocation captures a new closure.

## Transport, bounds and lifetime

Source/executor/archive bytes reuse the existing Linux sealed-descriptor transport.
The native gate expands a fixed bootstrap selector only after verifying the
compiled-in source digest. Maintained bootstrap source is not copied into gate
control JSON. Ordinary/provider implementation selection remains explicit.
Control frame/partial/aggregate limits remain unchanged.

The source artifact is capped at 1 MiB, at most 128 modules and 128 resources,
and must also fit the explicitly selected profile's source limit. Development
witnesses select finite 128 KiB and 1 MiB source profiles while retaining other
builder limits; they do not enlarge the old default 4 KiB profile. Native payload
admission charges descriptor counts and a conservative source-copy allowance
against existing limits. This is not full aggregate RSS/platform qualification.

The native parent prepares/seals import archives before producer file limits are
applied. Workers read them via retained `/proc/self/fd` descriptors, not temporary
disk archives. A task's small managed-output limit therefore remains intact.
Descriptor/process lifetime handles forced termination as well as normal cleanup.
Source and dependency bytes are never fetched from their original paths at run;
passive inspection/replay needs neither original source, wheels nor Python.

Native extensions, non-UTF-8 Python sources and namespace-package distribution
support require separately qualified profiles; this candidate refuses unsupported
files rather than searching ambient installations. Dependencies must support ZIP
imports/resource APIs; libraries requiring real filesystem package paths need a
separately qualified prepared-environment profile. Construction calls made inside
retained helper modules currently retain honest whole-artifact fallback locations;
entry call sites keep precise generated-artifact coordinates. Full multi-source
diagnostic/parity and installed-distribution support remain G2 work.

## Storage boundary and verification

lf/2 now declares `native-bootstrap: 2` and `prepared-python: 1` in its required
semantic manifest, independently of physical DDL and raw SQL provenance. Old
unsupported semantic cuts refuse without migration; record transport lf/1 and
matched historical lf/1 readers remain unchanged.

`tools/tests/test_prepared_projects.py` exercises actual native positive/negative
execution, an established prepared pathspec library, grants, changed/missing
artifacts, Unicode/future/docstrings, small file outputs, finite forced exits and
source-free/no-Python replay. Formatting/type policy and commands are recorded in
`docs/development/python-maintenance.md`. G1 readiness requires clean affected
qualification and independent review, not this document or a source-level probe.

## Native dependency successor

The pure `/1` closure does not accept native extensions. Native dependencies use
the separate `/2` candidate and require explicit `--native-extensions` during
offline preparation with compatible local hashed wheels. That candidate is
limited to prepared Linux x86-64 with 4 KiB pages and CPython 3.13.15. It loads only
declared, compatible extension modules from sealed descriptors after permission;
it does not activate ambient site-packages, resolve arbitrary ELF dependencies,
or change `/1` limits. Neither candidate promises general interpreter, wheel,
platform, or installed-distribution support.
