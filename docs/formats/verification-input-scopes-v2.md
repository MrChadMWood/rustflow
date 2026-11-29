> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Verification input scopes, version 3 (retained document path)

`tools/input_scopes.py` captures three independently hashed UTF-8 JSON manifests.
Entries bind repository-relative path, SHA-256, byte count and executable mode.
The canonical digest uses sorted JSON keys and compact separators. Explicit
added/removed/changed sets compare two captures. This is developer evidence,
not product acceptance or an authentic-build signature.

- **Product:** native sources/manifests, local dependency source, embedded Python,
  schemas, contracts and candidate profiles. Unknown files are conservatively
  product AND verification inputs, rather than assumed irrelevant by suffix.
- **Verification:** tests, tools, xtask, fixtures, benchmark protocols and historical
  qualification inputs. All historical evidence is currently included
  conservatively because the existing governance suite consumes historical
  artifacts. Future narrowing needs explicit consumed-input evidence.
- **Control:** active ledger/instructions/decisions and documentation. Documentation
  is also conservatively verification input. It is not assumed executable merely
  because a new handoff or historical receipt was added.

Literal Rust `include!`, `include_str!`, `include_bytes!` and `#[path]` module
paths are resolved and promoted transitively into the including code's scopes.
Valid macro token spacing is recognized. Unknown dynamic
includes, external/unlisted/missing files and symlink inputs refuse capture.
The `.opencode/opencode-loop/` harness exclusion matches the existing recorder.
Toolchain, prepared dependency/image identities and environment remain separate
run bindings; repository closure equivalence alone never authenticates a binary.

## Existing runner integration

Use `record_graph_progress.py --input-scopes --run-mode MODE` to opt into a
version-2 receipt and scoped `source-manifest.json`. Existing receipts and their
legacy manifest bytes remain untouched. `source_sha256` binds the whole scoped
manifest; `input_scope_sha256` exposes the independent identities. A changed
control snapshot is recorded without being called a changed executable.

| Mode | Execution | Permitted evidence |
|---|---|---|
| developer | selected boundary suite, prepared incremental target | named tests only; no clean-build or full-suite claim |
| integration | full existing affected recipe, fresh locked/offline nonincremental target | integrated recipe for exact recorded source; dirty Git scope is explicit |
| qualification | same complete recipe, clean Git source required before running | clean-source/build recipe only; task exits/release still need their own admission/review |

Legacy `--focused` maps to developer mode; it conflicts with a full integration
or qualification request. Qualification refuses dirty source, including dirty
ledger, before executing commands. The recorder does not declare LF-T011 DONE.
Scoped receipts retain initial/final Git status; qualification also checks
clean source at the final evidence cut, before writing its new output packet.
Its explicit scope is clean-source verification, rather than relabeling a
dirty integration packet. Ignored build/evidence caches remain separate inputs.
Required focused named witnesses must occur in that exact focused packet;
observations from the regression packet cannot substitute for a missing case.

The new scope API's build-equivalence predicate checks all three manifest shapes
and seals, canonical paths, exact entry fields/types and equal supplied
environment bindings. It is not used to skip tests or reuse a binary
automatically. Environment bindings are caller-supplied comparison data, not
proof that the compiler/dependency/image identities were measured. Before any
automatic cache admission, a required measured environment/artifact contract
and compiler-derived dependency closure are needed. This static repository
inventory is not a general Rust parser or a proof of arbitrary build-script/
code-generation dependencies; raw-text matching can conservatively reject code
inside comments. The current inspected build has no identified omitted native
embedded input. Old/malformed/modified manifests refuse input equivalence.
Missing input, added source, SDK/schema/profile changes, fixture/evidence changes,
embedded control assets and prose-only control changes have negative controls.

## Retained source bytes versus code roots (version 3)

The original version-2 policy scanned every enumerated `.rs` as code. Retained
raw copies are not compiled at their copied locations; interpreting their relative
includes there caused `UNLISTED_EMBEDDED_INPUT` before the selected-provider build
journey could start. Version 3 changes **code-root selection**, not scope membership:
all those bytes remain conservatively hashed product/verification inputs.

Within the existing `ownlogs/management-20261111/` archive, copies with an archival
role (before/tested/source/formatted/rejected/corrected/failed/traced) and bytes
matching a recorded Rust input digest are data roots. The existing included JSON
source/before/manifest/provenance/native records supply path-to-digest maps or
path/sha256 entries; unrecognized JSON cannot grant this role. This is not receipt
acceptance, historical PASS transfer or an authenticity claim. Unknown files such
as `ownlogs/active.rs` and `new-source.data` retain conservative treatment.

The six original exact raw-copy selections in `RETAINED_RAW_COPIES` cover two superseded
Plan-scanning experiment files (`completion-selection-17-review.md`, lines 6–9)
and four formatting-stage copies (`pure-candidate-loan-07-format.patch` and
`pure-candidate-loan-08-format-owned.py`/`-format.json`). These are explicit data
roles, not directory-wide exclusions or a new dependency registry. Changed bytes
still change the product hash; new neighboring files are not granted their role.
`owned-profile-source/provenance.json` records the removed candidate's original
Rust hashes and role without an additional selection.

One additional exact data selection, `history-segment-source.rs`, preserves the
removed regressing lazy-segment candidate explicitly identified in
`ownlogs/management-20261111/completion-selection-prior-todo.md` (lines 65–66) and
`launch-body-prior-todo.md` (lines 64–65). Its known removed-source role, not a suffix
or performance assumption, distinguishes it from neighboring unknown code. All
bytes remain hashed and all seven exact selections obey the code-activation guards.

Actual `include!` and `#[path]` references override **both** data-selection routes
and recursively scan the consumed code, including non-Rust suffixes and nested
assets. `include_str!`/`include_bytes!` consume raw data without compiling it.
Unlisted (including Git-ignored/hidden), missing, dynamic, external, unsafe and
symlink consumed inputs still refuse capture. This does not generalize the static
scanner into compiler/build-script dependency discovery.

### Static Cargo entry points: correction after the first v3 review

The first v3 prototype incorrectly treated a Cargo-selected archived entry point
as data. The reviewer demonstrated a literal `[[bin]].path` pointing into an
archival copy whose `include_str!(".hidden-input")` changed compilation without
changing the enumerated product manifest. Its prior four-build positive journey
did not exercise that boundary and is not approval of that unsafe policy.

That Cargo correction used policy
`CONSERVATIVE_UNKNOWN_WITH_PROVENANCE_BOUND_ARTIFACT_DATA_AND_STATIC_CARGO_ROOTS_V2`.
It is retained evidence of that correction, not the current reuse policy. Schema
version remains 3; the subsequent module-traversal correction below changes the
policy identity again. Neither earlier-v3 policy nor v2 manifests can authorize
current-policy build equivalence.

Capture follows only the root `Cargo.toml` and its active static workspace/member
and local path dependency/patch graph (including inherited and target-specific
dependencies conservatively). Nonrecursive workspace member globs and literal
exclusions are supported; recursive member globs and wildcard exclusions refuse.
Arbitrary target/dependency path globbing, external paths, symlinks, unlisted
manifests/targets, unresolved targets and unsupported nested workspaces refuse
with explicit `*_CARGO_*` errors. Inactive archived Cargo manifests are not roots.

Literal `[lib].path`, `[[bin]]`, `[[example]]`, `[[test]]`, `[[bench]]` paths and
`package.build` are code roots regardless of suffix; conventional automatic
lib/bin/example/test/bench/build roots are checked too. Product lib/bin/build
roots and their embedded inputs inherit manifest scope; test/example/bench roots
are verification inputs. Scope's ordinary conservative unknown-file rules remain.

**Cargo-selected entry points or active package manifests inside the retained
`ownlogs/management-20261111/` archive explicitly refuse** with
`UNSUPPORTED_ARCHIVAL_CARGO_CODE_ROOT` / `UNSUPPORTED_ARCHIVAL_CARGO_MANIFEST`.
This bounded unsupported-target guard applies to both provenance-derived data and
the exact raw-copy selections, before either can hide compiled inputs. It does
not ignore archive bytes or claim arbitrary archive-package module resolution.
Ordinary explicit `include!`/`#[path]` promotion continues to scan archived code.
Static Cargo admission is not feature resolution, execution of Cargo metadata,
or discovery of arbitrary dynamic build-script/code-generation inputs.

### Activated archival modules: bounded fail-closed traversal

A second concrete review counterexample promoted an archived `mod.rs` with
`#[path]` from ordinary current code. Its implicit `mod child;` left the archived
child in data status, hiding the child's ignored `include_str!` asset. Direct
include/path promotion alone was insufficient, even though the ordinary native
dependency journey remained valid at its original cut.

Current policy is
`CONSERVATIVE_UNKNOWN_WITH_PROVENANCE_BOUND_ARTIFACT_DATA_STATIC_CARGO_AND_ARCHIVE_MODULE_GUARD_V3`.
At the **code-processing point**, any active source under
`ownlogs/management-20261111/` containing a `mod` word token refuses with
`UNSUPPORTED_ARCHIVAL_MODULE_TRAVERSAL`. This includes promoted provenance-derived
copies, all exact data selections, unknown archival code roots, and code included
with non-Rust suffixes. It covers raw/Unicode child identifiers without attempting
module-name or child-path parsing. Inline modules, attributed modules, and `mod`
inside comments/strings can conservatively refuse too; this limitation is explicit.

Inactive data and `include_str!`/`include_bytes!` consumption do not compile the
archived text and do not trigger this guard. Active archived code without module
tokens still scans its explicit includes/path inputs as before. No general Rust
module resolver, feature resolver, proof registry or directory-wide exclusion is
introduced. Old V1/V2 policy manifests retain their historical scope but cannot
authorize reuse under this corrected policy.

Manifest schema_version is now 3 with a distinct policy identity. Version-2
manifests remain historical evidence under their original semantics and cannot
authorize version-3 build equivalence. The existing recorder retains receipt
schema_version 2 but records `input_scopes_version` from the captured manifest;
no old receipt is rewritten. The older integration history below remains scoped
to its original version-2 tooling.

## Historical version-2 implementation notes — not live task status

The following paragraphs retain their original version-2 evidence scope. Their
in-progress wording described that earlier cut, **not current LF-DX002 status**.
The pre-retirement ledger subsequently recorded LF-DX002 DONE. No older
PASS or manifest is rewritten by this clarification or by the Cargo-root repair.

At that historical cut, LF-DX002 remained in progress pending integrated source-bound
mode/manifest evidence and its own exit review. The initial scope-test run failed with
`ModuleNotFoundError: input_scopes` before implementation; all subsequent focused
controls are retained separately from earlier native stabilization qualification.
Two further negative controls initially failed (10-test run, two failures,
0.014 seconds): an unlisted symlink alias resolved onto a listed embedded file,
and an `include!` code file without a `.rs` suffix hid a nested include. Capture
now rejects the alias before resolution and scans explicit code includes
transitively regardless of suffix. These are evidence-closure fixes, not native
worker authorization changes. Scoped recorder runs include all four helper/
scope admission suites in addition to the selected native boundary.

The independent review of `scoped-input-integration` identified valid macro
spacing, `#[path]` modules, self-consistently hashed malformed manifests and
Rust ignored/filtered test admission gaps. Three input-scope witnesses failed
in a 13-test red run (0.017 seconds); the Rust completeness witness first failed
to import its not-yet-implemented admission function. Current controls cover
these cases. The recorder now refuses ignored/filtered/failed/empty or missing
Rust summaries, in addition to Python incomplete outcomes. The passing older
integration receipt remains bound to its original tooling bytes.
