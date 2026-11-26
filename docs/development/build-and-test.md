# Build and test RustFlow from source

These are commands for contributors using a checkout, not a runtime installation
recipe. Use the [candidate capabilities](../reference/candidate-capabilities.md)
to choose a user journey. Run the commands below from the checkout root.

## Build the native CLI

Use the Rust toolchain pinned in `rust-toolchain.toml`, a native compiler and
linker, and the dependencies selected by `Cargo.lock`. If your Cargo registry is
already populated, add `--offline` to use only local inputs.

```sh
cargo build --locked -p flow-cli --bin flow
target/debug/flow version
```

If you set `CARGO_TARGET_DIR`, run `flow` from that output tree instead. A native
build does not install Python or authorize workflow execution. For a bounded
execution example, use the [local quickstart](../runbooks/local-candidate-quickstart.md).

## Select tests

Choose the smallest check that reaches the changed boundary. For example, run
`cargo test --locked -p flow-model --lib` for native model tests. Use
`cargo test --workspace --all-targets --locked` for workspace verification.

The Python selector uses exact `module.Class.test_method` names. Discovery
lists cases at their defining test class, not inherited copies in fixture
subclasses. Current `--case` selections are validated even with `--list`;
historical reader cases (including inherited aliases) require `--compatibility`.
Use a prepared development environment for discovery and current selection,
which import test modules even when only listing. If you need to prepare one,
use an already installed CPython 3.13 and
the hash-locked development wheels (add `--offline` when the wheels are cached):

```sh
uv venv --no-python-downloads --python 3.13 .venv-dev
uv pip sync --python .venv-dev/bin/python --only-binary :all: --require-hashes \
  tools/requirements-dev.lock
```

The focused example below verifies test bindings, not workflow execution:

```sh
.venv-dev/bin/python -B tools/project.py test-tools --list
.venv-dev/bin/python -B tools/project.py test-tools \
  --bind-source \
  --case test_acceptance_bindings.AcceptanceBindings.test_binding_status_scope_inputs_and_exact_selectors
```

For a longer campaign, first run an exact representative case like this one.
The runner reports exact cases and omissions for discovery, and emits the
result as JSON on stdout (test progress and diagnostics go to stderr). The
report separates selected IDs, actual per-case results and fixture-level
outcomes. Cases blocked by class or module setup are `NOT_RUN`, not skips
counted as executions. An inherited method can be explicitly selected once;
selecting multiple aliases of the same defining method is refused. Empty,
failed, skipped or expected-failure selections are nonzero. `--bind-source`
is optional, for exact current execution on a clean committed cut. It checks
Git identity and cleanliness before and after; save stdout and stderr outside
the checkout if needed. This binds only repository source, not ignored inputs,
the interpreter environment, separately built executables, fixtures or
profiles. Record those separately for native proof. No product qualification
is implied. For dirty development cuts, `python3 -B tools/input_scopes.py
--manifest` inventories source scopes; compare product, verification and
control separately, and keep the manifest with the run that consumed it. An
inventory is not a run result or build attestation.

To inspect a graph recorder's current campaign without building or writing
evidence, use `python3 -B tools/record_graph_progress.py --plan --focused
--inventory /absolute/path/to/prepared-inventory.json --out
qualification/progress/LF-T011/new-run`. Its Python cohorts go through the
same owned-case selector (`test-tools --module test_name.py`, optionally with
`--match`). A current oracle needs its exact full-ID pass and its observation
in the same targeted batch. Historical and compatibility requirements are
reported as separate, unrun oracles; they cannot satisfy qualification. A
required current oracle that did not run is still missing. The unavailable
workflow-reuse preparation-refusal oracle remains required; the current
SOURCE-finalization refusal does not replace it. Current graph checks do not run
retired baseline or verification commands; `check-contracts` is only a
structural check. Graph development and integration record control-only and
Git-metadata drift separately from product and verification drift. Clean
qualification still requires a stable clean Git cut; it is not a product or
release claim. The prepared inventory is an explicit, separately hashed input.

Native integration checks need the prepared test interpreter and dependencies
(including `jsonschema` where used), locked Cargo inputs, and each test's named
profile and fixtures. Some fixtures use `.venv-dev/bin/python` and `.cargo-home`
relative to the checkout. The physical SDK handle and builder SDK ordering
cases also require `RUSTFLOW_TEST_FIXED_PYTHON` set to the absolute path of
the provisioned fixed interpreter (or an alias); the harness checks the
fixed path and image pins. This is separate from the interpreter used to run
the test selector. For harness imports of the SDK, set
`PYTHONPATH="$PWD/python"`. Use separate scratch output for parallel builds and
fixtures. Missing inputs, errors, and skips are not passes.

The passive binding, YAML frontend, batch, frontend corpus, local-reference,
and identity tests honor explicit Cargo paths. Unless a test explicitly
requires a separately identified executable, they build the current checkout's
CLI with locked offline inputs and use the executable reported by Cargo.
Their request files go in system scratch, not a checkout-local `target`.
The ordinary SOURCE, asset authoring/reuse, and publication journey harnesses
also select the current executable from Cargo's reports. Asset authoring and
reuse select the release build; the SOURCE and publication harnesses select
debug, including the publication API example. The trusted-builder and native
Python workflow fixtures also use Cargo-reported debug executables. The shared
selector caches each Cargo-built executable per test process and build profile.
To reuse an explicitly built current `flow`, supply its absolute path as
`RUSTFLOW_CURRENT_DEBUG_CLI` or `RUSTFLOW_CURRENT_RELEASE_CLI` and the expected
SHA-256 as the matching `*_SHA256` variable. Record the source and build profile
when producing the digest. The selector verifies the bytes and rejects pinned
compatibility binaries; the digest alone does not establish source provenance.
This override applies only to harnesses using the shared selector. Companion
examples are selected from their own Cargo reports, not from beside the CLI;
the parallel-workflow harness selects both its CLI and example in release mode.
Suites with their own named artifact inputs retain those paths. For these journeys, set
`FLOW_NATIVE_TEST_FIXTURE_ROOT` to an existing scratch directory if the checkout
has no local `target` directory.
The passive archive journey uses the same current CLI selector and writes its
retained receipts to `FLOW_NATIVE_TEST_FIXTURE_ROOT` or system temporary
storage. If the test runner is not the admitted interpreter for that journey,
set `FLOW_PASSIVE_ARCHIVE_PYTHON` to the absolute executable path. Neither
current route uses historical `ownlogs` for output.
Keep harness-only development dependencies outside the relocated interpreter
tree. The journey preparation helpers pass `-B` explicitly so their isolated
Python invocations do not add bytecode to the admitted runtime tree.
SOURCE, publication, and asset tests share workspace setup and command
transport through `tools/tests/source_journey.py`; keep case-specific assertions
in the suites rather than importing a test class for these mechanics.
The trusted-builder and Python workflow harnesses likewise share setup and
command transport through non-test fixtures. Collection operator and asset
profile overrides apply to their selected cases, not to discovery or other suites.
The frontend corpus test verifies its immutable manifest against the five
exact oracle sources retained under `tests/fixtures/yaml/oracles`. The v1
manifest's historical locators are provenance, not required paths.

List the separate predecessor-reader selection with
`python3 -B tools/project.py test-tools --compatibility --list`. The checkout's
`tests/fixtures/compatibility/README.md` and adjacent reader manifest describe
the exact inputs and digests; the command without `--list` requires those
inputs. They are not bundled, and a supported acquisition route is not yet
established. Never substitute a current reader or count listing as verification.

#### Private historical replay

`test-tools --historical --list` lists the additional historical cases omitted
from current discovery. Run one with `test-tools --historical --case
module.Class.test_method` in a private, explicitly provisioned checkout. Cases
reported separately as `recorded_cut_only_cases` are not runnable from this
checkout even with `--historical` or an inherited alias; use the recorded cut
and inputs. This selection includes old evidence and archived reader checks,
fixture setup
that needs old local inputs, and historical slice-exit admission checks. Keep
their original paths, hashes, tools and prerequisites; a missing input is not
a skip or a reason to substitute another build. The current source checkout
does not ship these private inputs or acquire them. When replaying old
`record_*` recipes that refer to retired commands, use the recorded source cut
and its matching inputs. These recipes and old receipts are not a default
developer suite, and their E1/E2 or exit meanings do not transfer to current
focused runs. All `record_slice.py` command-line recipes are recorded-cut
only. Current authoring and config component recorders retain failed receipts
when required review bytes are unavailable or changed; this does not grant
component credit.

For the candidate-store transition matrix, set
`RUSTFLOW_CANDIDATE_TRANSITION_PACKETS` to an absolute directory containing
the five pinned receipts and their referenced reader files at the recorded
relative paths. The test verifies the receipt digests independently of the
packet, then verifies each reader copy before execution. The pre-generation
and asset prejoin controls remain listed but refuse before launching a reader
until independent identities for those exact inputs are recovered.

### Fixture-dependent native controls

The Store builder cycle diagnostic and Runtime source-handle unit tests use
the checked-in `tests/fixtures/store/native-cycle-diagnostic-v2` fixture. Its
recorded paths are synthetic provenance, not runtime dependencies; replay
does not require the generating interpreter or source tree. Use a supported
local filesystem for writable test scratch; tmpfs can fail before the
asserted Store error. Historical v1 replay requires its recorded cut and exact
private inputs, not the v2 fixture.

The Store DX008 completeness control reads the checked-in
`tests/fixtures/store/workflow-members-one-dx008-completeness-meter` fixture
under the original DX008 profile. Its recorded source and interpreter paths
are synthetic provenance; the control does not need those paths to exist.
The separate ordinary-profile 100k diagnostics are not qualified by the DX008
result. Provision the exact original completeness `manifest.json` with its
named member files alongside it. The diagnostics pin the manifest at SHA-256
`3c7b7c8b6b6571c7f51223d4f8729420f817032600a2bd838ce01a3c0ef9bd09` and
check the selected files before opening a disposable copy. Use
`--input FLOW_COMPLETENESS_100K_FIXTURE=/absolute/path/to/manifest.json`.
Use the original cut for replay of the previous DX008 image.

The passive repair member edge control requires a freshly generated fixture and
the exact current-source CLI that generated it. With the prepared test Python,
an existing scratch root and a **new**, nonexistent fixture output path, run:

```sh
CARGO_TARGET_DIR=/absolute/scratch/target FLOW_NATIVE_TEST_FIXTURE_ROOT=/absolute/scratch \
  FLOW_REPAIR_FIXTURE=/absolute/scratch/repair-fixture PYTHONPATH=tools/tests \
  /absolute/prepared/python -B -m unittest -v \
  test_repair_member_evidence.RepairMemberEvidence.test_partitioned_accepted_producer_has_exact_observed_consumer
python3 -B tools/project.py test-native --offline --release \
  --case workspace::publication::repair_tests::accepted_member_observed_edge_cut_proof_and_joint_budget \
  --input FLOW_REPAIR_FIXTURE=/absolute/scratch/repair-fixture
```

Use the same `CARGO_TARGET_DIR` and checkout for both commands. The journey
builds the release CLI and records its SHA-256 in the generated fixture; the
native runner builds its own current Cargo CLI and refuses a different digest.
It copies the fixture into per-case scratch, never modifies the supplied tree,
and routes the current CLI rather than an ambient executable. The fixture has
native partitioned acceptance and a completed consumer, with consumer capture
performed only by the native control after pinning its old snapshot. This is a
focused test fixture, not a compatibility reader or release qualification.

The original 100k native LFAR is also a specialized input. Supply it with
`--input FLOW_ARCHIVE_100K_FIXTURE=/absolute/path/to/native-ordinary.lfar`.
The tests verify the exact bytes listed in `tests/fixtures/archive/README.md`.
The original codec assertions still apply, including cases currently blocked
by `RESOURCE_LIMIT`. The checked-in 200k pair has dedicated tests and cannot
satisfy missing 100k inputs or assertions. Ordinary Cargo builds and tests
do not require either external 100k fixture.

Use `python3 -B tools/project.py test-native --list` to list the supported
Rust selectors and their exact `--input NAME=PATH` requirements. For
example, with the original workspace and matching profile provisioned:

```sh
python3 -B tools/project.py test-native --offline --release \
  --case workspace::independent_native2_controls::dependency_current_exact_native_selection \
  --input INDEPENDENT_NATIVE2_FIXTURE=/absolute/path/to/native-workspace \
  --input INDEPENDENT_NATIVE2_PROFILE=/absolute/path/to/matching-profile.json
```

Repeat `--case` to run cases that can use the same supplied artifacts. Inputs
are explicit; similarly named environment variables are not a fallback. The
command builds each selected locked Cargo test harness once and, for the
running-cut cases, its `flow` CLI. It prints their paths and SHA-256 digests.
Use an isolated `CARGO_TARGET_DIR` for parallel builds. Both ordinary and
opt-in libtest cases are run by exact name. A filtered-out or ignored result
is not a pass; each selector must execute and pass exactly once.

The v1 task-log reader control also runs through `test-native`. See
`tests/fixtures/compatibility/README.md` in the source checkout for its exact
command. It requires a pinned predecessor executable
and a closed v1 workspace. Instead of copying the entire workspace, the Rust
test verifies and copies only the named members it consumes.

Independent native2, independent launch admission, and archive running-cut
controls are opt-in: the ordinary workspace suite does not provision their
historical inputs or the running-cut CLI and Python. Run them through
`test-native` with the inputs below. An ignored entry in the workspace suite
does not satisfy any of these checks.

| Cases | Supply |
| --- | --- |
| Independent native2 | A genuine native-writer history containing the child allocation at sequence 33, its content files, and its unchanged profile. The other-root case needs an independently initialized second workspace. |
| Independent launch admission | A genuine native launch history with admission at sequence 35 and a launch transition at sequence 36, before gate release; pass its unchanged profile. Supply a distinct other workspace for the origin control. |
| Launch handoff, finish, worker and derivation | Supply a matching native launch history and its unchanged profile. Choose the fixture for the case: the file lookup needs declared file output, mapped completion needs a completed mapped task, and derivation needs the expected admitted construction. A completed history is not a substitute for a pre-release admission. |
| Archive running cut | Pass a prepared, supported executable Python interpreter as `FLOW_ARCHIVE_TEST_PYTHON`. The tests start their own workflows and use the checked-in 100k and 200k profiles respectively. `--release` selects the optimized build without changing either profile; a 200k pass does not close a 100k refusal. |
| Archive inventory closure | Pass a pristine native workspace containing a completed ordinary workflow under `builder-linux-dx008.json`, not an LFAR file or a workspace left by a corruption control. |

Supply trusted, frozen workspace directories with `format.json`,
`metadata.sqlite`, and all associated native files. Do not copy from a live
writer or synthesize a positive with SQL. For native2 and launch controls the
runner copies each workspace and profile per case, preserving file modes, and
removes the disposable copy afterward. Workspace symlinks and special files
are rejected. It passes the exact 100k archive and completeness manifest by
path so the Rust harnesses can check the bytes they consume.
The runner does not acquire fixtures, validate their provenance, or qualify a
release. If a required artifact is unavailable, report that case as unverified.

## Find the contract for a change

```sh
python3 -B tools/project.py task LF-T011 --tests
python3 -B tools/project.py check-contracts
```

The first command joins the task to static acceptance cases and reports any
maintained commands with their scope and coverage, or an explicit unavailable
or conditional status. The second checks the static catalogs and counts those
route dispositions; it does not execute tests. Neither runs product
qualification. A focused test may cover only
part of a case; for a refusal test, reach the named gate rather than fail at an
unrelated prerequisite. Record the source cut, actual executable, fixture,
profile and exact command with the outcome. A predecessor, a changed profile,
or a previous pass is not evidence for a current original-profile run.

Start implementation changes from the [native crate boundaries](../architecture/engine.md)
and the [architecture decisions](../index.md#architecture-decisions). The root
`CONTRIBUTING.md` in the checkout gives additional contributor entry points.
For the locked docs preview and optional search tools, see the checkout's
`docs/development/public-docs.md`.
