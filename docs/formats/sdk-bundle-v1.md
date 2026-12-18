> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# SDK bundle v1 — native metadata/content boundary

LF-DX003 introduces one bounded package contract for installed SDK, builder and
fresh task workers. `flow-model::sdk_bundle` currently implements its pure native
manifest/content admission. Native sealed materialization and verified Python
loading are now connected to both production builder and fresh task workers.
The old fragment protocol and synthetic `_install` package have been removed.
Complete affected integration and clean task-exit qualification remain required.

## Manifest and identity

The exact manifest fields are:

```json
{
  "schema_version": 1,
  "protocol_major": 1,
  "bundle_id": "fingerprint:sha256:<full canonical fingerprint>",
  "modules": [
    {"path": "flow_sdk/__init__.py", "sha256": "sha256:<full digest>", "size_bytes": "0"},
    {"path": "flow_sdk/authoring.py", "sha256": "sha256:<full digest>", "size_bytes": "5"}
  ],
  "entrypoints": {
    "installed": "flow_sdk",
    "builder": "flow_sdk.authoring",
    "worker": "flow_sdk.authoring"
  }
}
```

This is a shape example, not the shipped SDK's module inventory. Paths are
strictly increasing ASCII Python identifier components rooted at `flow_sdk/`,
ending in `.py`. Packages require their own declared `__init__.py`; module/package
name aliases, traversal, absolute paths, backslashes, duplicate names and missing
parents refuse. Unknown fields, versions, undeclared entrypoints, noncanonical
decimal lengths and malformed digests refuse independently of the fingerprint.

`bundle_id` uses the existing version-1 `fingerprint` domain over the entire
manifest with only `bundle_id` removed. Existing `localflow\0` identity bytes and
all old domain IDs are unchanged. Every module's exact bytes, length and path,
protocol version and entrypoints therefore contribute to the aggregate identity.
The independent two-module empty-init/`pass\n` vector is
`fingerprint:sha256:edf2e68ffe91789f5d6b6a92e8dc88e0c6b132621b6023265ebc59681f8388f2`.
It was derived separately using Python JSON/SHA-256 and the published preimage.

## Boundedness and authority

`SdkBundleBudget` supplies finite, positive limits for module count, individual
module bytes, aggregate bytes, manifest bytes and path bytes, alongside existing
structural JSON limits. There is no guessed production default or increase to
control-frame, task-payload or deadline limits. Tests admit an actual 20,000-byte
module under an explicit 32 KiB per-module / 64 KiB aggregate fixture profile,
and reject both declared and actual overruns. These numbers are fixtures, not
qualified release defaults. Shipped-package/default sizing and parent memory/
verification-work accounting remain part of the transport integration.

`SdkBundleManifest::parse` checks the complete metadata set. `verify` checks the
entire ordered module-byte set, exact length/digest and UTF-8 encoding before
returning `VerifiedSdkBundle`. Its private construction and immutable borrows
prevent safe Rust callers from replacing admitted bytes. This pure API opens no
paths, executes no code and grants no worker/task permission. Physical handles,
inode/content guards, EOF and cleanup must be verified by the runtime adapter;
the model tests do not establish those observations.

## Shipped inventory closure

The shipped inventory is `SOURCES` in `crates/flow-runtime/src/sdk_bundle.rs`.
The sealed loader serves only those modules. Any other `flow_sdk` import
refuses with `UNDECLARED_SDK_MODULE`, including one from the shipped
`flow_sdk/__init__.py`. Add each new module imported by a shipped module to
`SOURCES`. Also add it to the installed `PACKAGE_FILES` list when the
installed package's `__init__.py` imports it.
`shipped_package_is_closed_under_its_own_sdk_imports`
(`crates/flow-runtime/tests/sdk_bundle.rs`) checks this without an
interpreter.

Before this check existed, `flow_sdk/_inbox_resolution.py` was imported but
not shipped. Every prepared Python/YAML builder failed before evaluating
project code. The builder exited 125 and wrote only `BUILDER_FAILED`. The
native parent then reported `IPC_TRUNCATED`. The builder now reports one of a
fixed set of loader codes on its last stderr line:
`BUILDER_FAILED UNDECLARED_SDK_MODULE`, `UNDECLARED_SDK_IMPORT` or
`AMBIENT_SDK_IMPORT`. If the channel closes, the parent briefly waits for the
builder to exit. It reports one of these codes instead of `IPC_TRUNCATED`
only when the builder exits 125 and its last stderr line is exactly that
line. All other failures keep their existing transport code. No other builder
stderr bytes are surfaced.

## Existing trust/permission order to preserve

- Builder: verified isolated bootstrap handshake; native environment and retained
  capture/approval binding; fresh `authorization.authorize(scope)` immediately
  before source/package grant. Project code executes only after BUILD and SDK
  verification. AST identity emission precedes project evaluation. Candidate
  definitions remain native-revalidated proposals.
- Task: durable launch/admission and borrowed store `TaskExecutionPermit` precede
  preparation. Package bytes in the current handshake are data, not execution.
  HELLO/ACCEPT precede typed EXECUTE_PERMISSION. Bootstrap checks exact permission
  before loading the digest-bound executor and SDK, then retained source/AST/
  top-level callable checks precede task invocation. Secret resolution and the
  pre-digest native restrictive completion guard retain their separate order.
- Installed SDK, builder and worker must consume the same package sources.
  The new loader must refuse ambient `flow_sdk` substitution/undeclared project
  imports and verify every declared module before any author code runs. A
  verified handle/guard and immutable admitted bytes must bridge verification
  to execution; a pathname-only check is insufficient. No network package
  acquisition or resident interpreter is introduced.

Cross-boundary callers inspected: `sdk_bundle::AUTHORING_SOURCE`, former `authoring_fragments`,
`python_builder::{builtin_dependencies,BuilderSession::build}`, task-worker
`bind_sdk`/handshake, `builder.py`, `bootstrap.py`, `task.py`, authoring `_install`,
and installed `flow_sdk/__init__.py`. They now converge on the package; the
authoring-source digest remains truthful per-file environment provenance,
not a transport path or whole-SDK ceiling.

## Current verification and limits

Seven new native tests cover a complete >16 KiB package, exact content views,
version/identity/order/duplicate/unknown-field attacks, module alias/traversal/
parent/entrypoint attacks, finite declared limits, missing/reordered/modified/
oversized/non-UTF-8 actual content and an independent identity vector. A
correctly hashed non-UTF-8 proposal isolates encoding refusal; sorted malformed
path proposals use valid entrypoints, and a positive nested-package witness
isolates parent/package admission. The initial
red build rejected the absent `sdk_bundle` API (with dependent type-inference
errors). Initial formatting check reported only new-file formatting; `cargo fmt`
resolved it. All 52 flow-model tests and flow-model all-target Clippy pass.

Read-only independent AI review `ses_eac9f481effePrbFAgTYVeuikU` found no confirmed
consequential flaw in this pure API and recommended partial-boundary acceptance.
It identified masking in two negative controls: invalid UTF-8 was rejected first
by its mismatched digest, and malformed paths retained undeclared entrypoints.
The isolated controls and positive nested-package case above address those test
gaps. The reviewer did not rerun suites or approve a task/release exit.

This is developer evidence for a pure boundary, not a completed LF-DX003 exit.
Stable-handle/path replacement and deletion, early EOF, genuine worker execution,
installed/injected parity, source-free native inspection, measured bootstrap/
memory costs and full affected suites are required at transport integration.

## Canonical container and Linux handle adapter

`flow-runtime::sdk_bundle::SdkPackage` embeds the exact SDK source inventory
from `python/flow_sdk`. Private modules participate in the same aggregate identity
as public modules, including the passive manifest adapter `_manifest.py`.
The [prepared-project candidate](prepared-python-project-v1-candidate.md) uses this
delivery without adding a runtime dependency resolver. There is no second
hand-maintained SDK. Container bytes are `RFSKD001`, a four-byte big-endian
canonical manifest length, the canonical manifest JSON, then each exact module
in manifest order. No decompression, archive extraction or path lookup occurs.
The entire container has an independent SHA-256. A small descriptor carries
format/bundle identity, full container digest/count, loader offset/count/digest
and the explicit package budget plus independently native-selected interpreter
search paths. No SDK source is sent in control frames.

The Linux adapter creates CLOEXEC/ALLOW_SEALING memfd, writes the admitted
container, sets SEAL/WRITE/SHRINK/GROW, verifies seals and independently rehashes
the complete sealed file with a fixed 64 KiB buffer. The same immutable file is
sent as exactly one SCM_RIGHTS descriptor plus marker `S` over the existing
private Unix stream. Safe rustix APIs own the native descriptor; no product Rust
`unsafe` or public listener is introduced. `sdk_handle.py` receives at most eight
descriptors (rejecting extra/truncated messages), verifies CLOEXEC, regular type,
count, seals and full digest on the received handle, reads bounded bytes with
`pread`, and closes every received descriptor before returning immutable bytes.
Descriptor arrival and file-read work retain a three-second candidate bound.

The receiver's loader-offset slice is independently digest-checked before its
trusted code executes. `_bundle.py` then verifies the whole canonical container,
manifest and every module, including strict duplicate-field JSON parsing,
canonical counters, UTF-8 and compile-only syntax checks. Only a separate
`install(role)` context evaluates verified modules. It requires isolated/no-site
mode, exact independently native-selected search paths, the three standard
import finders and a bounded scan rejecting cached standard-library modules or
package paths with outside origins. This ambient-free bootstrap contract covers
transitive standard-library imports as well as direct ones; a root-only import
guard is insufficient. Verification without a selected environment does not
authorize installation. The context rejects ambient SDK substitution, restricts
SDK imports to declared modules or the selected standard library, and removes
only its own module instances/finder on exit or failure. Native task/compile
permission must still precede entering that context in the production bridge.
The small receiver also checks the isolation/path/finder selection before
executing the trusted bundle loader. Native HELLO/launch selection, rather than
an SDK/user assertion of desired paths, must supply this environment binding.
This is a fresh-bootstrap loading contract; it does not sandbox arbitrary
subsequent author code that modifies Python's import machinery or system files.

`contracts/sdk-bundle-budget.json` records a provisional, unqualified Linux
candidate: 64 modules, 256 KiB/module, 1 MiB total source, 16 KiB manifest and
256-byte names. These finite artifact/bootstrap limits are separate from the
unchanged 16 KiB control frame/64 KiB control aggregate and current deadlines.
Native materialization checks four package representations against the existing
invocation memory reservation; this is an accounting check, not a bound on
Python code/AST/RSS or a qualified released default. Final sizing/load/work/memory
qualification must use the eventual full shipped SDK. The physical probe records
its own before/after high-water RSS and receive/verify/compile/install time as
candidate observations, not performance acceptance.

## Retained loader/handle development controls

- Ten Python loader tests exercise complete >16 KiB module loading, wrong/
  missing/changed/reordered/oversized content, versions/identities/fields/limits,
  later syntax or resealed UTF-8 rejection before any initializer, ambient SDK
  preservation, direct/transitive project-module refusal, cached stdlib/custom
  finder substitution, unselected environment rejection and canonical-container
  EOF/extra/reordered bytes. Execution witnesses use isolated/no-site child
  processes; pure metadata verification remains callable without importing SDK.
- Two native runtime tests check shipped metadata/container and actual seal
  write/resize/add-seal denial with exact readback.
- The native `sdk_bundle` example transfers the sealed shipped package to a real
  isolated/no-site Python child, with no Python PATH/project lookup needed by
  the loader. Three Python handle tests include all package exports, six real
  hostile modes (mutable, wrong size, multiple, truncated ancillary, marker and
  digest), observed unchanged `/proc/self/fd` sets and finite withheld-FD timeout.
  Known native sender/child processes are reaped. This probe is not gated task
  admission or a replacement for the actual builder/task permission tests.

Initial Python-loader and native-materializer runs failed on their absent APIs.
The first physical transfer run failed because this prepared Python build lacks
`fcntl` seal constant names (two failures/four errors). Linux UAPI values were
inspected and bound explicitly; actual Rust seals and hostile handles exercise
that binding. The original dependency inventory correctly reports two feature
changes and is retained unchanged. See
`docs/dependencies/sdk-handle-feature-review.md` for the reviewed net/SCM_RIGHTS
successor inventory and unchanged lock/source/advisory limits. None of these
packets establishes production transport qualification; current wiring is
described below and needs its own successor integration evidence.

Independent AI review `ses_eabee1a61fferydnczLOzAGHtL` verified the original
source-bound loader/handle packet and reproduced a real ambient-import flaw:
SDK `import logging` could import a temporary project `traceback.py` and execute
its marker. That old packet remains passing for its own selected tests, with
this uncovered limitation retained. The independently selected isolated path/
finder/cache contract above and three new negative controls address the finding.
The first stricter native positive probe then correctly refused the fixture's
virtualenv alias `lib-dynload` path. The fixture now selects the exact qualified
interpreter executable used by native launch; the equality assertion remains.
No path guard was weakened or interpreter/profile pin changed.

## Production delivery, permission and compatibility

Both trusted native bootstrap sources include the same small `sdk_handle.py`
receiver. Bounded call-location observation moved intact into the declared SDK
module `_locations.py`, rather than expanding the builder's control-plane source
or shortening code to fit it. Python source/partial/control-frame/aggregate and
product deadline limits are unchanged. There is no old-fragment fallback.

After environment/capture checks, the native builder materializes the package,
then reauthorizes the exact compile subject immediately before sending its
`SDK_BUNDLE_V1` descriptor/subject frame and sealed handle. Marker-byte transfer
spends the same control aggregate and uses existing absolute-deadline/log-pump
backpressure supervision. The Python builder can receive/verify package data
before BUILD, but does not load/evaluate any SDK initializer until the complete
matching BUILD grant is received. The observed source AST identity still precedes
project evaluation. A context-managed package load owns the SDK namespace.
The native builder releases the outbound package, grant buffers, and sealed
source/archive handles after their last use in delivery, before reading the
candidate. The native capture, semantic descriptor, and candidate slot used for
validation/readback remain live.

Task preparation binds an independently native-constructed package descriptor to
the environment's `builtin:flow_sdk/bundle-v1` digest. The package budget source
is also environment provenance. The stored context's `sdk_bundle_digest` names
the entire container, replacing the old single-source field. Fresh preparation
checks the permit's SDK digest against the exact native descriptor already in
the private handshake inputs, and checks the selected executor bytes again.
The full input comparison still precedes consuming `TaskExecutionPermit` and
sending typed EXECUTE_PERMISSION. The native container bytes are released after
sealing, not retained through the fresh recheck. This ownership change does not
bound joint native and worker memory. Package data in negotiation is not
execution permission; SDK installation and source/callable evaluation occur
only after that permission.
Secret delivery and the native pre-digest completion guard retain their order.

The public transport test checks complete SDK client/authoring exports in the
real builder and two fresh workers, durable environment/admission package binding,
and native source-free inspection with no Python PATH. It also compares the
normal installed-source import's authored candidate to the native sealed
Definition using identical native context. This is installed-source/injected
parity, not wheel/install/distribution qualification.

| Stored candidate | Exact SQL SHA-256 | Current disposition |
|---|---|---|
| Pre-SDK named scalar | `8e51c318e08cb65a3a8c2de435789e0beaf53999b179d6021fe79305d05dcb21` | Retained exact bytes in `tests/fixtures/store/pre-sdk-bundle-schema.sql`; matching qualified reader in prior checkpoint |
| SDK bundle contexts | `94bddec413b87d5b1901b08a30cf915ef18bf440f73ac726c0ad43d6ec11b31d` | Current candidate; exact guard required |

The SQL table structure did not change, but persistent context meaning did.
The successor schema digest deliberately refuses old single-source contexts
with UNSUPPORTED_STORE_SCHEMA. A digest-only mismatch test proves refusal even
when SQLite's schema signature is identical. Existing pre-named structural
refusal reconstructs its exact old bytes from the retained fixture. Neither
path migrates, deletes or recreates a user workspace; old Result/record domain
encodings are not rewritten.

The first public transport test failed IPC_TRUNCATED on the old incomplete SDK.
During implementation the native fresh-permit recheck exposed an additional
`bind_sdk` caller at compile time; it now uses the same immutable package description.
The first successful workflow then exposed a fixture error: stored environment
`canonical_body` is a payload, not an envelope. The assertion was corrected
without changing storage. Current targeted public/named/secret/context/provenance/
diagnostic tests pass; full integration disposition is recorded separately.

The first aggregate integration invocation was interrupted by the outer tool's
1,200-second bound while the developer suite was still running. Thirteen earlier
command exits were zero, but no complete suite count/PASS or initial manifest
survived from recorder memory. Four existing native observation packets and the
scratch build/workspaces are retained at the failed receipt's referenced paths;
subsequent process census found no Python/Rustflow test workers. This is explicit
INCOMPLETE_OUTER_TOOL_TIMEOUT, not a product timeout or a passing suite.
The successor selects an explicit finite 1,500-second aggregate verification
allowance and a larger outer tool allowance. Product, per-case, source, payload,
IPC and worker deadlines are unchanged. The existing recorder now checkpoints
initial binding and completed command streams in its ignored owned scratch so
another outer interruption cannot discard those completed observations.
