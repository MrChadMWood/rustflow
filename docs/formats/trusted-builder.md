> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Supervised isolated trusted builder — internal single-source candidate

`flow-runtime::python_builder`, `python/rustflow_worker/builder.py` and the
`trusted_builder` example implement the D04/I03 authoring bridge for one retained
Python source. It is a trusted authoring process, not a Python scheduler or task
executor. Its `build_definition(context)` entry returns a candidate definition
payload. Task callables are declared, not invoked by the bridge.

## Two independent gates

The fixture requires an explicit `--trust-project` action. It captures the selected
non-secret source, registers the expected environment and records owner-scoped
TRUSTED_COMPILE approval. Source/environment/approval/policy identities are bound
into the durable native launch request. The native gate still requires its separate
`CommittedPermit` after process registration; compile trust cannot release it.

After native release, the pinned interpreter starts only the embedded, verified
`-I -S` builder bootstrap. It disables bytecode-cache writes before stdlib imports.
The private inherited control socket is separate from stdout/stderr. The parent
checks HELLO's channel binding, challenge, bootstrap digest, interpreter version,
ABI and qualified prefix/search-path values. No project source is sent yet.

Immediately before BUILD, the parent obtains owned retained inputs from the live
compile authorization, checks the selected environment against the actual
interpreter image/ABI and consumes a fresh subject/owner/deadline/byte check. It
sends those exact owned bytes, never a project pathname to reopen. Rewriting the
original file after capture therefore cannot replace the consumed source.

For a prepared archive, the shared builder/task receiver checks the sealed file's
size and hashes bounded reads before retaining its descriptor. It does not keep
a second full archive buffer during that verification. This does not establish a
joint builder memory bound or a hard process-memory limit; the original native
admission, per-read limits and deadlines remain authoritative.

## Protocol, identity and validation

The finite I03 authoring protocol uses length-prefixed strict JSON: initialization,
BUILDER_HELLO, BUILD, pre-import CODE_IDENTITY, then CANDIDATE. It is separate from
the closed twelve-message runtime-worker catalog. Length, cumulative traffic,
JSON structure, binding and absolute deadlines are checked. Logs are drained with
the private exchange so a full pipe cannot deadlock construction; their existing
memory/spool budget still applies. Source printed to stdout is never control.

The verified bootstrap parses the exact approved source into a Python AST and
emits a location-free AST digest **before project code executes**. Rust computes
the `fingerprint` ID from the `PYTHON_AST_V1` descriptor and selected interpreter
identity. The same parsed AST is compiled/executed. This avoids using the raw
source-snapshot ID as semantic implementation identity: comments/layout remain
source-map provenance instead. This conservative module-level identity is a
candidate codec, not the full LF-T013 language/closure identity freeze.

Rust revalidates the returned shape, source/environment/module/implementation and
resource bindings, and map byte ranges/pointers. It computes record IDs itself.
The supported pilot uses ASCII semantic identifiers, independent Python tasks,
literal inputs, no schedule/mapping/partition/branch/continuation/custom-validator
features, and OPAQUE_NONCACHEABLE dependency treatment. Task and output declaration
order is normalized. Other shapes reject rather than being quietly approximated.

The environment is explicitly OPAQUE_NONCACHEABLE: actual image, ABI and bootstrap
are bound, but full loaded library/dependency closure is not certified. Policy
references and task semantics remain subject to later admission checks. Returned
records are marked SHAPE_AND_BINDINGS_ONLY; they cannot authorize task execution.

Only a valid proposal plus observed gate/descendant exit, launcher reap and log EOF
can produce `BuilderOutput`. The writer commits local quiescence, then atomically
records definition, source map, implementation fingerprint and a grouped receipt.
The construction command is bound before launch; lost-reply replay returns its
original outcome without rereading/importing source. Interrupted outcomes remain
unresolved even after local quiescence. See
[construction outcomes](construction-outcomes.md). There is no automatic source retry.

## Interpreter location qualification

Executing a pinned interpreter descriptor without a qualified argv[0] produced
the observed CPython diagnostic `Could not find platform dependent libraries
<exec_prefix>`. The implementation now preserves descriptor-pinned execution but
sets argv[0] to the observed canonical prepared interpreter path. Identical binary
copies under unqualified prefixes still reject. In the relocated candidate,
the canonical path must be `<root>/bin/python3.13` on Linux x86-64 GNU. The root
must contain only `bin` and `lib`; `bin` must contain only the reviewed image.
`python-relocated-runtime.json` pins one exact `lib` tree, independently of
where the copy is placed. Neither the project nor the selected interpreter can
supply a replacement digest. The native constructor verifies it before
admission; the native gate verifies it again before launching Python. Builder
HELLO and the SDK receiver check the selected prefix/search paths, not paths
proposed by the child. Launch still clears the environment and uses `-I -S`;
the relocated lane also uses `-B` so it does not populate the verified tree.
Tree verification does not guarantee that the selected paths fit the builder's
16 KiB control frame. HELLO carries the full prefix, exec prefix, and search
paths; long absolute roots can exceed the frame limit even for a matching tree.

The relocated contract hashes a domain marker (`rustflow-python-runtime-lib-v1`
plus NUL), then the sorted depth-first `lib` tree. Each entry has a one-byte
kind (`D`/`F`), four-byte big-endian UTF-8 path length and root-relative path;
files also have an eight-byte big-endian length and their bytes. Links and
non-regular files are rejected, as are extras such as `python313.zip`, venv
config, site packages and bytecode caches. The verifier caps work at 2,048
entries, 96 MiB of file content, depth 12 from `lib` and 512 bytes per
root-relative entry path.

`python-fixed-runtime.json` pins the SHA-256 of the exact canonical executable
path bytes (no newline) separately from the interpreter image digest. Only an
exact fixed-path match permits the legacy aliases and the reconstruction of
the two prefixes and ordered search paths from that canonical root. The
original `python-bootstrap-location.json` observation stays in private
historical custody and is not a current runtime input. The relocated lane
does not broaden the fixed exception. Put the relocated copy outside project
control and keep it stable for the invocation. The gate pins the executable
descriptor, not the live filesystem or the host system loader/libraries. This is not a distribution
contract, arbitrary-code sandbox or cacheable dependency-closure claim. The
interpreter identity and `OPAQUE_NONCACHEABLE` environment semantics are
unchanged. No installation occurs at launch.

For a disposable relocated fixture, use the existing reviewed CPython 3.13.15
installation as input. Copy only `bin/python3.13` and `lib` to a new root
(including one with spaces). Omit `lib/pkgconfig`, `lib/libpython3.13.so` (the
symlink), `lib/python3.13/site-packages` and all `__pycache__` directories.
These are preparation rules for this particular input, not runtime exclusions.
Set `RUSTFLOW_TEST_RELOCATED_PYTHON` to the copied image, `RUSTFLOW_TEST_FIXED_PYTHON`
to the exact fixed interpreter (or an alias to it), and
`RUSTFLOW_TEST_FIXED_PYTHON_RECORD` to the private historical observation.
Run the focused tests with external `CARGO_HOME`, `CARGO_TARGET_DIR` and `TMPDIR`:

```sh
cargo test --locked --offline -p flow-runtime --lib python_worker::observation_tests -- --include-ignored --test-threads=1
```

The focused test temporarily mutates the disposable copy and checks that the
gate will not exec it. Do not point it at a shared installation.

## Executed oracles

```sh
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_trusted_builder.py -v
```

Real processes exercise both gates, retained-source mutation, owner death during
user import, observed builder/helper pidfd death, output budgets, a forced 4 KiB
log pipe, protocol-looking stdout, forged other-attempt control data, invalid
models, early exit without a proposal, unqualified interpreter prefixes and task
body non-execution. Identity controls compare comment-only source changes and
different returned task order. The initial red run found the missing driver;
the log-pipe test exposed the interpreter-prefix issue before the location fix.

This is not a hostile-code sandbox. Trusted compilation may execute source-level
effects, as explicitly authorized for each fixture. It does not grant publication,
profile/performance/distribution approval, task execution, complete source-map
semantic truth or generic exactly-once behavior. Full SDK/YAML/blueprint support,
environment closure, hard resource enforcement and independent review remain open.

The pilot now registers a [finite fresh-task policy](execution-policy.md) and binds
that ID into the launch, grouped outcome and returned definitions instead of the
earlier genesis-only placeholder. Its task role/profile and creation provenance
are checked; registration still grants no execution permission.
