# Python and authoring boundary

Read [scope](../../architecture/initial-release.md) and [workflow](../WORKFLOW.md).

Implementation entry points: `python/flow_sdk; crates/flow-frontends; crates/flow-cli`.

For the opt-in local OpenLineage CLI and producer helper, see
[standard observation ingest and inspection](../openlineage-observation.md).

Provide readable ordinary Python/CLI/declarative authoring over the native model.
False/None returns succeed by default; declared checks interpret verdicts. Routine
IDs and acceptance are automatic. Multi-assets remain one task; per-input/output
selections can differ. Resources, I/O, typed config, sensors, schedules, definitions
and factories lower to the common lifecycle. Ordinary packages supply integrations;
there is no required provider registry or custom interpreter tree. Preserve clear
APIs, transactional declaration errors, useful diagnostics and secret hygiene.

### Plan admission lives in the native table

The SDK validates argument values and builds the request; it does not decide
whether a backend, storage kind or route admits a plan. Those rules are rows of
the native admission table (`crates/flow-cli/src/bin/local_preview/wire/rules.rs`),
checked before launch through `flow-local plan check --json` and rendered as
`PlanRefused` at the author's source line (see the
[SDK protocol](../../formats/local-preview-python.md#plan-admission-diagnostics)).
Add a new combination refusal as a table row with its removing stage, which
regenerates `docs/reference/refusals.tsv`. `tools/tests/test_local_sdk_route_rules.py`
fails when `python/flow_sdk` gains a raise naming a backend, storage kind or route;
its allowance for the remaining sites only falls. Tests assert diagnostic codes;
with `RUSTFLOW_LOCAL_ENGINE` set to a built `flow-local`, the SDK refusal tests and
`test_local_plan_request_rules` ask the engine itself.

### Ordinary resource failures

Ordinary scalar and named runs on SQLite and PostgreSQL retain
`resource_setup`, `resource_cleanup`, or `resource_setup_and_cleanup` as a
failed task's `stage`. Only these fixed labels are retained; provider exception
text and live values are not part of the outcome. Already-open resources
still close in reverse order when setup fails. Lifecycle failure does not
honor a provider's `RetryTask` and does not release success dependents.

Cleanup must succeed before ordinary output publication. An object
`output_write` failure is separate: an earlier immutable blob may have been
installed by that attempt, but a failed required named bundle has no accepted
slots. User-managed external writes can also remain visible after failure.
Resuming a settled failed run does not repeat those effects or reopen the
resource.

A resource key selects a factory; it does not serialize claims. An ordinary
compactor and an ingester can both declare the same resource while each runs
under its own native claim. Returning a scalar from either task records an
ordinary result without manufacturing asset or check evidence.

### Exact-key expansion discovery (S18 development boundary)

The source fixture uses a private `flow_sdk.authoring._encode_keyed_rows` helper
for a trusted `DAG.keyed_map` managed-file producer. It serializes a finite
iterable of `(stable_key, {input_name: literal_value})` pairs. Use logical keys,
not enumeration indexes, and pass the same `input_names` as the declaration.
In the fixture's producer:

```python
from flow_sdk.authoring import _encode_keyed_rows

data = _encode_keyed_rows(
    discovered, input_names=["label"], max_rows=128, max_bytes=4096
)
output = context.output_file()
with output.open() as stream:
    stream.write(data)
return output
```

Match `max_bytes` to the producer's file-output budget. The fixture helper
sorts and checks duplicates by case-sensitive Python NFC, but retains the
original spelling in each row. It returns no partial stream on error; an empty
batch produces a zero-byte file. The helper is not exported as public SDK API:
the Python interpreter and native validator may use different Unicode tables,
and authoring limits do not represent native profile-dependent admission. Native
validates the accepted file independently and uses NFC for identity, not to
rewrite row or payload bytes. For key-only discovery, declare `input_names=[]`
and pass `(key, {})` rows.
Children keep the existing template input bindings. Fixture sorting is not
a change to the existing discovery transport's source-order semantics. See
the [Definition-declared keyed expansion reference](../../formats/workflow-declared-keyed-expansions-candidate.md)
for the template and producer declaration.

The native template binds each row's exact literals to the retained Definition
and derives the child task path from the template contract and canonical key,
not the row's position. The retained seal also pins actual producer bytes;
later discovery is not allowed to replace inputs behind that seal.
`DeclaredExpansion.test_exact_keyed_producer_restarts_on_original_plan_after_first_durable_child`
uses an ordinary trusted Python producer and three keyed workers on source-built
SQLite with explicit fixture capabilities. It kills the source driver after one
child's receipt is durable. Stopped-engine reads refuse reversed raw rows and
a same-key changed payload in place of the accepted bytes, without changing
metadata. The successor then uses the original seal despite changed discovery
input and removed authoring source, keeps the first receipt and allocation
unchanged, and runs only the remaining children before collecting the results.
The test checks the exact bindings and receipts, one attempt per task, and
passive replay without a worker. This fixture exercises a separate native
Definition route. The [installed SQLite `--keyed-child` route](../../runbooks/local-preview.md#run-keyed-children-from-one-ordinary-json-result)
uses the stock JSON return path and supports one producer and one plain leaf.
The worker receives one sealed read-only descriptor for the original row and
binds the exact declared keywords to that callable. For the focused installed
journey, run `python3.14 -E -s -B tests/installed/ordinary_keyed_children.py
/absolute/path/to/cp314-preview.whl` against a matching stock wheel.

### Dependency authoring

`flow_sdk.local` discovers a flat source graph without executing it. Strings
and bare task references in `inputs` and `after` resolve to the same task or
explicit output names. A module's literal `infer_inputs = True` setting can
be overridden by each `@task(infer_inputs=...)`. Ordinary YAML can set the same
Boolean on the manifest or a task; it lowers into the same static Python
planner. Only the resolved bindings are emitted in the plan. The isolated
verifier and worker derive them from the retained source again.

In the graph SDK, `DAG("name", infer_inputs=True)` enables the same opt-in
for required unbound keyword parameters; `@task(infer_inputs=False)` opts
out. Inference matches canonical invocation names in the current task group
(or at the graph root when ungrouped). Decorator `inputs` and `after` accept
canonical task path strings and registered `Task` declarations. A
declaration with multiple invocations needs a concrete reference such as
`call.output("rows")` for data or `call` for ordering. Existing invocation
arguments can still supply explicit values and concrete output, configuration
or context references. A decorator input and an invocation argument for the
same parameter are a duplicate declaration.

On both surfaces a parameter default can declare the data input instead of
`inputs`: `def consumer(rows: list[dict] = producer.output)` is
`inputs={"rows": producer}`, and `producer.named_output("slot")` selects one
declared output. A graph `Task` is `Task[P, R]` and `producer.output` is typed
`R`; on `flow_sdk.local` the decorated function is typed as a `TaskFunction`
protocol with the same `output`. At runtime the default is a dependency marker
that refuses any use as a value. A default with an `inputs` entry for the same
parameter is refused. Define the producer first, or use `inputs` for a forward
reference. The marker form, `named_output(name)`, is separate from an
invocation's `call.output("name")` selection.

Discovery happens before finalizing dependency requests. Defaults and
injected parameters retain their existing behavior; no annotation is used
for inference. Output types and ordinary successful values, including false,
null and empty collections, keep the existing handoff and codec semantics.

### Generated asset fragments through native Definition construction (S19)

Source-built `flow_sdk.prepare.prepare_yaml` uses the shared native
AssetWorkflow fragment parser before reading task modules or writing a
prepared project. On a YAML refusal, `YamlPreparationError` is a `ValueError`
with `code` and a structured `diagnostic`. `python -m flow_sdk.prepare --yaml`
prints the native refusal as JSON on stderr. Duplicate task keys and asset
producers retain both original key locations. Conflicting predecessor-group
pins retain both original value locations and both exact IDs, in declaration
order. Preparation checks the diagnostic digest against the bytes it read
before returning locations. If an empty fragment has no lexical span, the
diagnostic gives the fragment's pointer and labels the enclosing `fragments`
key as the anchor.

`test_prepared_yaml_fragments.py` uses the source-built `flow` and the reviewed
builder interpreter to compile a generated bundle after removing its original
YAML and Python files. It checks the committed native Definition ID, producer
ports, mapped DATA edge, predecessor-group pin and original YAML task-key
anchors. Merge conflicts refuse before a bundle or workspace exists. A
different mapped input pin can still pass passive validation and bundle
preparation: the native Definition validator joins the actual resolved input
and group pins and returns `PREDECESSOR_INPUT_CONTRACT_MISMATCH`. That refusal
has no committed Definition, worker, or task admission. This source-build
control uses the existing writer for supervised construction bookkeeping;
the native mismatch currently returns the code without two YAML pin spans.
The fixture performs no task execution and does not establish registered
mapping resolution or mapped scheduling.

Run the focused proof with the [reviewed builder interpreter](../../../contracts/python-builder-interpreter.json)
and a private Btrfs fixture directory, without the installed wheel:

```sh
TMPDIR=/absolute/private/btrfs/scratch CARGO_BUILD_JOBS=2 \
  CARGO_TARGET_DIR=/absolute/private/target \
  /absolute/path/to/reviewed/python -B tools/project.py test-tools \
  --module test_prepared_yaml_fragments.py
```

The stock wheel's [`validate-asset-yaml`](../../runbooks/ordinary-yaml.md#validate-generated-asset-declarations)
remains passive. [`flow materialize --yaml`](../../runbooks/ordinary-yaml.md#materialize-one-required-asset-from-yaml-on-sqlite)
joins AssetWorkflow authoring to the stock SQLite materializer for one required
unpartitioned bytes output. Before opening a writer, the native materializer
reparses the exact YAML frame, checks the Definition and verifies its port and
coordinate against the publication contract. The ordinary source verifier
independently checks the executable before the existing native claim. Installed
mapped-input execution still needs the authored output and input ports to bind
an owner-pinned mapping to the exact accepted input at admission.

### Ordinary object handoff: first implementation cut

Keep existing undecorated scalar returns inline. Use `@task(output_codec="json")`
for strict JSON-shaped Python values (string keys, lists, finite floats and
signed 64-bit integers, with no automatic coercion). Use `"pickle"` for
explicitly trusted protocol-5 Python data, or
`output_codec={"id": "custom", "version": 1, "module": "my_codec"}` for an
ordinary installed module exposing `encode(value, file, version)` and
`decode(file, version)`. Opt in to each general-Python decoder in trusted
source; no automatic fallback. An optional `max_bytes` in a codec declaration
overrides the 16 MiB default within 1 byte–64 MiB. Each attempt may stage up to
128 MiB of distinct predecessor objects, in addition to its output. Object
classes and codecs must be importable from ordinary installed packages, not from a dynamic
DAG namespace. This cut uses explicit codec selection and imports of these
packages inside task bodies; broader project loading remains open.

The wire normalizes each opted-in output to `id`, `version`, `max_bytes` and
optional `module`. The complete task-to-descriptor map is retained canonically.
Its digest is the ordinary graph's output contract in SQLite; PostgreSQL local
CAS also binds the storage provider into the contract. The exact plan pins
the same map; inputs resolve the producing task from its accepted receipt,
never a current default. `ReturnValue::Artifact` records the accepted bytes,
not decoder meaning or logical asset coverage. Native gives the worker only
attempt-local file handles and bounded metadata. Inputs are verified and sealed
before decoding; output scratch is not the CAS. The runner writes and verifies
durable bytes before native acceptance. Inspection reads only retained metadata.
The ordinary runner resolves predecessor receipts, exchanges with the worker,
and finalizes each attempt once through the common lifecycle. Inline values,
legacy bounded bytes and managed files are adapted at the transport and storage
boundaries. The legacy bytes adapter remains until its installed uses can be
covered by this mechanism; it does not define a second object lifecycle.

Unconfigured ordinary Python and YAML SQLite `run`/exact `resume` use an
explicit private `--artifact-root`. `--workers 1 --max-attempts 1` lets the
runner stop cleanly after one claimed attempt, then exact `resume` continues
pending work without recreating a producer. Verify structured and packaged object
handoff above the control-frame ceiling, accepted-input reuse after restart,
size and stage failures and passive inspection. Known decode, input read,
encode, size-limit and output write failures are fixed failure codes, not safe
retries. An exact `RetryTask` from an opted-in body uses the existing native
ordinary retry authority with the same retained codec plan; acceptance and
unknown outcomes retain the same fences and holds. Linked JSON rerun does not
support retry declarations. Shared access, broader configured codec support,
checkpoints, deadlines, named outputs, required scientific
fixture qualification, and resource/asset composition remain release obligations.

The local PostgreSQL route supports **ordinary Python runs and exact source
resume** with built-in JSON v1 and inline scalars. For unconfigured execution:

```sh
flow run dag.py --postgres --artifact-root /absolute/private/cas --workers 2
flow inspect --postgres
flow resume dag.py --postgres --artifact-root /absolute/private/cas --workers 2
```

Set `RUSTFLOW_POSTGRES_DSN` to the trusted Unix socket and a dedicated empty
database for `run`; use an existing private directory for the CAS. `local.run`
and `local.resume` take `postgres=True` and `artifact_root=...`. Resume uses
the original database, complete source, and CAS. It checks the retained plan and
required accepted inputs before registering a worker, then dispatches only
never-dispatched work. Held or unresolved attempts are not repeated. Both CLI
and SDK inspection read the retained codec and reference without source, worker
processes, or CAS bytes. This unconfigured PostgreSQL route does not admit
retries, deadlines, assets, pickle or custom codecs. It does not launch a
shared provider or authorize cross-host access.

For unconfigured local JSON `run` and `resume`, `--workers 1 --max-attempts 1`
uses the existing per-command attempt budget. After the attempt completes, the
runner reports the retained frontier without claiming another task. It does not
change the retained plan, receipt protocol, or recovery rules. See the
[operator commands](../../runbooks/postgres-preview.md#stop-and-resume-an-ordinary-json-graph).

[Configured placement](../../runbooks/local-preview.md#place-a-python-json-object-graph)
uses the same tagged JSON plan and CAS with a complete placement file in place
of `--workers`. SQLite also accepts the ordinary bounded fixed or exponential
retry policy on this route. Replacement checks queued and retry-waiting input
bytes outside SQL and compares the observed task cut in the policy CAS
transaction. The new worker registrations apply to future admissions; existing
attempts retain their fences, and replacement preserves retry eligibility and
budget. Configured PostgreSQL JSON supports the existing fixed one-retry policy;
unconfigured PostgreSQL JSON and shared object execution still refuse it.
[Artifact restore](../../runbooks/ordinary-rerun.md#restore-missing-bytes-from-an-exact-backup)
can reinstall exact bytes for an accepted placed JSON object from an independent
copy, using read-only SQL and without source or a placement file.

See the [source-built fixture](../../../benchmarks/ordinary-postgres-microbatch.md#source-built-strict-json-v1-successor-boundary).

#### Opt-in scientific object fixture

For trusted, same-environment SQLite runs, install compatible packages in the
worker environment. Return the library object directly from
`@task(output_codec="pickle")`; the consumer's `@task(inputs={"value": "producer"})`
binding receives the decoded object, not a filename or an artifact handle.
Pickle can execute code when decoded. Trust the source, producers and stored
bytes; a matching digest proves integrity, not trust. Use the same compatible
Python and library environment on resume. This does not promise cross-version
interchange or preserve an array's strides or memory layout.

The fixture stops after one attempt, checks the retained pickle v1 contract and
local CAS digest, then resumes in a new CLI process. It checks the original
run/revision and producer receipt, one body execution per task, and report
equality on reopen. The typed consumer asserts:

- **NumPy:** a 1 MiB `ndarray` made from a non-contiguous slice, with exact shape,
  `int64` dtype and values beyond binary64's exact integer range. The fixture
  also checks that its retained pickle is larger than the worker control frame.
- **pandas:** a `DataFrame` with ordered columns, a named integer index, nullable
  integers, and nullable nanosecond timestamps with winter and summer
  `America/New_York` offsets.
- **Polars:** a `DataFrame` with ordered schema, nullable `Int64`, empty string
  distinct from null, and nullable zoned datetimes with exact epoch nanoseconds
  and winter/summer offsets.

Add `--placed` to exercise the same object on configured SQLite. The consumer
starts with only an offline profile, remains at epoch zero, and resumes in a
replacement slot under revision 2. The fixture checks both retained worker
admissions. Both slots use the same trusted package environment; this does
not establish cross-version decoder compatibility.

Use a fresh venv for each of these glibc Linux x86_64 lanes, with regular
(GIL-enabled) CPython and an original wheelhouse. pandas uses the host's
`America/New_York` zoneinfo and no optional extras. Lock filenames are
`tests/installed/ordinary_scientific_${lock}_requirements.txt`:

| CPython | `case` | `lock` | Primary stock wheels |
| --- | --- | --- | --- |
| 3.13.15 | `numpy` | `cp313_numpy` | NumPy 2.5.5 |
| 3.14.7 | `numpy` | `cp314_numpy` | NumPy 2.5.2 |
| 3.13.15 | `pandas` | `cp313_pandas` | pandas 3.1.1, NumPy 2.5.5 |
| 3.14.7 | `pandas` | `cp314_pandas` | pandas 3.0.5, NumPy 2.5.2 |
| 3.13.15 or 3.14.7 (separate runs) | `polars` | `polars` | Polars 2.2.0, `polars-runtime-32` 2.2.0 (`cp311-abi3`) |

Use only the original PyPI wheels with the exact filenames and SHA-256 in the
locks. Upstream attribution: [NumPy](https://pypi.org/project/numpy/),
[pandas](https://pypi.org/project/pandas/),
[python-dateutil](https://pypi.org/project/python-dateutil/),
[six](https://pypi.org/project/six/),
[Polars](https://pypi.org/project/polars/), and
[`polars-runtime-32`](https://pypi.org/project/polars-runtime-32/).
Both pandas locks include python-dateutil 2.9.0.post0 and six 1.17.0. Retain
the upstream release/file metadata and the licenses and notices inside the
unmodified wheels. These are fixture-only locks, not RustFlow dependencies.

Run from a clean checkout of the exact RustFlow wheel source. For each row,
substitute the reviewed interpreter, the matching ABI wheel from the retained
artifact directory (with its exact source archive and `SHA256SUMS`), the stock
dependency wheelhouse, and the row's `case` and `lock`. The pip installs are
offline; use a private temp directory outside the checkout.

```sh
set -eu
python=/absolute/path/to/reviewed/python
wheel=/absolute/path/to/lane/matching-preview.whl
wheelhouse=/absolute/path/to/stock-wheelhouse
case=numpy
lock=cp313_numpy
revision=$(git rev-parse HEAD)
test -z "$(git status --porcelain)"
printf 'RustFlow source: %s\n' "$revision"
"$python" -I -B -VV
sha256sum "$(readlink -f "$python")"
uname -sm
getconf GNU_LIBC_VERSION
if [ "$case" = pandas ]; then
  sha256sum /usr/share/zoneinfo/America/New_York
fi
(cd "$(dirname "$wheel")" && sha256sum -c SHA256SUMS)
"$python" -I -B - "$wheel" "$revision" <<'PY'
import json
import sys
from pathlib import Path
from zipfile import ZipFile

wheel = Path(sys.argv[1])
manifest = {}
for line in wheel.with_name("SHA256SUMS").read_text().splitlines():
    digest, name = line.split("  ", 1)
    manifest[name] = digest
assert wheel.name in manifest, "selected wheel is not in the lane manifest"
with ZipFile(wheel) as archive:
    [entry] = [
        name for name in archive.namelist()
        if name.endswith(".dist-info/local-preview-source.json")
    ]
    source = json.loads(archive.read(entry))
assert source["commit"] == sys.argv[2], "wheel is from another source cut"
assert manifest[source["source_archive"]] == source["source_archive_sha256"]
PY
scratch=$(mktemp -d /tmp/opencode/rf-science.XXXXXX)
export TMPDIR="$scratch"
"$python" -I -B -m venv "$scratch/venv"
venv_python="$scratch/venv/bin/python"
pip_offline() {
  PIP_CONFIG_FILE=/dev/null "$venv_python" -I -B -m pip --isolated \
    --disable-pip-version-check "$@"
}
pip_offline install --no-index --no-cache-dir --only-binary=:all: --no-deps "$wheel"
pip_offline install --no-index --no-cache-dir --only-binary=:all: \
  --find-links "$wheelhouse" --require-hashes \
  -r "tests/installed/ordinary_scientific_${lock}_requirements.txt"
pip_offline check
pip_offline freeze
"$venv_python" -E -s -B tests/installed/ordinary_scientific_objects.py --case "$case"
```

For a development binding on the running interpreter's ABI,
`python3 -B tests/installed/ordinary_scientific_objects.py --provision "$wheel" "$wheelhouse" --case numpy --case pandas --case polars [--placed]`
performs the same offline venv creation, `--no-deps` wheel install, hash-locked
install from the matching lock and `pip check` in a fresh venv per case, then
runs that case there. It does not replace the reviewed-interpreter, clean
checkout and wheel-manifest checks above.

Retain the exact source revision, wheel/manifest and dependency hashes, actual
interpreter and package versions, platform/timezone inputs and journey log per
row. The fixture fails on missing dependencies. It is outside the maintained
qualification inventory and does not cover shared workers, retry/checkpoint
re-entry or broader R32-A acceptance. An older source cut's
result is not evidence for a successor wheel.

### Named ordinary returns: SDK authoring boundary (R32-M4-02)

The graph SDK can already construct a Definition with two required JSON
slots and bind one exact slot to a consumer keyword. This example is for
Definition construction:

```python
from flow_sdk import DAG, Output, task

@task(outputs={"right": Output(codec="json"), "left": Output(codec="json")})
def producer():
    return {"left": False, "right": 20}

@task
def consumer(payload):
    return payload + 22

with DAG("named_example") as workflow:
    consumer(payload=producer()["right"])
```

`definition_from_module` records `left` and `right` as separate required
`json` v1 declarations and emits both the `payload` binding and the DATA
edge `producer.right -> consumer.payload`. Selecting `left` changes the
binding and edge without changing the slot declarations; `result` is
undeclared on `producer`. The Definition records the actual module and
`.__wrapped__` selectors with the construction context's source and
environment identities. These fields describe the selected implementation;
the trusted builder must authenticate the context and implementation before
binding native invocations.

`flow_core::ordinary_named::lower_definition` checks the existing Definition
envelope and content ID after SDK construction. It uses the shared Definition
graph validator to join the binding, DATA edge and declared port. It accepts
one flat no-input producer with two required named JSON slots and one in-plan
consumer with one unmapped keyword binding and the SDK's default `result`
declaration. Both task paths match their declared top-level `.__wrapped__`
selectors, with the same module, source and environment and required-success
control. The lowering refuses other output shapes, mapped inputs and richer
declarations such as assets and checks.

The in-memory `NamedPlan` keeps the Definition ID and declared implementation
selectors, a sorted producer slot map and the exact `(producer, selected_slot,
consumer, parameter)`. Each entry is the existing `ObjectCodec`
(`id: json`, `version: 1`, `max_bytes: 16777216`, no module). The ordinary
default applies per slot: graph `Output` has no per-slot JSON byte-limit
field. The consumer's required managed `result` selects the same ordinary
JSON codec as a single return. That selection is separate from the native
output-contract digest for its executable invocation. During execution,
encode the complete producer mapping slot by slot and the consumer return
as one JSON value. The workspace SDK's tagged JSON Result records are not
ordinary object bytes.

At the builder seam, take both declarations and the exact edge from one
checked Definition. Pin the executable source, selectors, environment,
sorted slot descriptors and selected edge in the executable revision
preimage before deriving native invocation IDs. Follow the ordering used by
the [private named graph](../named-executable-origin.md#private-execution-boundary):
construct the `NamedReturnContract` under the native
`TaskOwner("definition:<executable revision>", "producer")`, use its digest
as the producer's `Invocation.output_contract`, and build `LocalNamedInput`
from the producer invocation, that contract, `right` and `payload`. Its
digest pins the consumer's `Invocation.inputs`; the required-success
predecessor alone carries no slot identity. At claim the exact original
producer receipt and complete named bundle supply the selected codec and
artifact reference. Both required slots must accept together; the consumer
receives JSON `20`, with expected result `42`. Neither planned bindings nor
ordinary named acceptance provide asset coverage.

`Snapshot::read_constructed_named_plan` reads a committed construction at
its exact commit cut. The caller supplies its construction ID and request
digest and the Definition-owned named output and input ports. The read
matches both ports against the lowered Definition and verifies the original
compile-approval record, retained source capture and environment through the
existing construction readers. It returns both `rustflow_captured.*.__wrapped__`
selections, the `NamedPlan` (including the managed consumer codec), the
captured bytes, and the `builtin:flow_sdk/bundle-v1` digest and size pinned
by the environment. Its scope is a single Python capture, with the plain
`PYTHON_AST_V1` construction fingerprint, on an active workspace. The
original cut is a workspace construction sequence; it says nothing about
native receipt visibility.

The `trusted_builder` fixture compiles and commits each SDK variant. A
separate `named-plan` process reads its proof after deletion of the original
file and again after a writer generation rollover. Wrong cuts, a sibling
slot, stale provenance and modified retained bytes refuse. The exact edge
still returns `PORT_EXECUTABLE_ENVIRONMENT_MISMATCH` from the existing
import-free `read_constructed_named_consumer` reader. The new read proves
retained construction identity, without loading the SDK bundle, checking a
worker or granting task admission.

The same fixture also exercises a check before invocation. The fixture
compares the retained SDK digest and size to the native shipped package, and
checks the reviewed interpreter selection against the retained environment.
An isolated CPython process receives the sealed SDK via the existing
receiver, compares its actual executable and `SOABI`, and reuses the task
worker's captured-source, fingerprint and callable-origin checks. With the
verified SDK installed in worker mode, both decorated wrappers resolve to
the retained source; their declarations have the exact producer slot set
and consumer keyword. The trusted fixture module's declarations are
evaluated, and a test hook fails on any task body call. Changed source,
SDK digest/size, interpreter image and ABI refuse before the module is
evaluated. This proves compatibility of the reviewed local fixture only;
the probe does not receive or simulate `EXECUTE_PERMISSION`.

The `trusted_builder` example's `named-native-plan` probe retains both
invocations as an inert pair in private SQLite. `SdkNamedOrigin` derives the
revision from the authenticated source and environment, SDK identity, both
decorated roles, output codecs and exact slot edge. The producer retains its
`NamedReturnContract` and the consumer independently pins its managed JSON
result codec, `LocalNamedInput` and required-success predecessor. The
[native retention boundary](../named-executable-origin.md#sdk-construction-retention)
describes the transaction, metadata-only replay, and claim refusals. The
explicit [first producer attempt](../named-executable-origin.md#sdk-producers-first-native-attempt)
now supplies live SQLite fence, lease and exact origin evidence for the next
permission boundary. The [native pre-import handoff](../named-executable-origin.md#native-pre-import-handoff)
joins that attempt to independently checked loader inputs and exercises
resolve-only permission in the isolated decorated worker. The
[private SDK journey](../named-executable-origin.md#private-sdk-producer-to-consumer-journey)
uses explicit producer and consumer actions on that same boundary. It
accepts both staged producer slots atomically, passes only the verified
`right` slot to `payload`, and accepts the consumer's managed JSON result
with exact input provenance. Both receipts replay from retained metadata.
The [owner-private installed operator](../named-executable-origin.md#installed-private-sqlite-operator)
now runs this bounded journey from the wheel's native binary with the exact
retained slot and per-output codecs.

Executable integration needs the following shared decisions:

1. **SDK executable compatibility.** The private environment predicate is
   for an import-free body. The real construction pins the SDK bundle plus
   trusted builder files and a reviewed CPython environment; a major/minor
   tuple alone does not bind the SDK that interprets these declarations.
   A bounded decorated route needs a native selection for the exact SDK
   bundle and a declared portable CPython/ABI compatibility rule, with
   construction-only dependencies distinguished from execution requirements.
   Keep the existing execution gate: a native attempt must authorize the
   exact retained pair and its loader inputs before importing project code.
   `TaskSession` emits the worker's typed `EXECUTE_PERMISSION` from a
   consumed workspace `TaskExecutionPermit`. In particular its permit ID,
   Definition, plan, environment and bound input values are checked against
   the prepared worker message. A native SQLite `Admission` supplies a
   fence and native predecessor evidence, but no `TaskExecutionPermit`.
   The private SDK fixture supplies a native-backed variant of the same
   sequence-1 frame, bound to one worker, role, and exchange.
   The private import-free worker remains a separate supported fixture.
2. **Executable plan and completion.** Today's `wire::Plan` carries one codec
   per task and producer task names as inputs. The executable plan needs the
   exact edge and producer slot descriptors from the retained pair. The
   private installed composition reads those descriptors from the exact
   retained construction. Ordinary plan lowering and public orchestration
   still need to carry them into that boundary.

#### Named YAML Definition construction

The passive named authoring adapter uses the bounded YAML parser and the
same native Definition normalization and `ordinary_named::lower_definition`
check as the Python fixture. For the same reviewed decorated Python
implementations and construction context as above, declare:

```yaml
schema_version: 1
dag_id: named_example
producers:
  producer:
    callable: named_example.producer
    outputs:
      left: {codec: json}
      right: {codec: json}
  consumer:
    callable: named_example.consumer
    inputs:
      payload: {task: producer, output: right}
    outputs:
      result: {codec: json}
```

`flow_frontends::validate_named_yaml` preserves each explicit codec and
the exact `{task, output}` binding in a passive manifest. It does not
import the callables. `flow_core::ordinary_named::yaml::lower_reviewed_definition`
takes the YAML text, the reviewed implementation identity, environment,
policy and resources, and the independently reviewed Definition-owned
named-output and input ports. It lowers the binding and DATA edge without
dropping the slot, checks the bounded named shape, and requires the exact
checked Definition ID and both typed ports to match the review. The
implementation identity describes the selected Python source, not the YAML
document. The caller still owns authentication of the source and context.

Each output independently declares required managed JSON v1. This slice
does not accept optional outputs, other codecs, asset declarations or
asset inputs. `result` is declared on the consumer, not an alias for a
producer slot. Changing `right` to `left` is a different Definition and
requires a different review. An asset output with the same owner and name
is not the reviewed named port.

The reviewed Definition constructor is separate from installed dispatch. The
[stock YAML named-pair route](../../runbooks/ordinary-yaml.md#pass-one-slot-from-two-required-outputs)
uses `tasks.NAME` for undecorated functions in one source file. Its passive
ordinary projection carries normalized codec descriptors and exact slot
bindings. The SDK lowers them into the same static declarations and stock
SQLite plan used for Python-authored pairs with independent JSON and trusted
pickle v1 slots. It pins the exact manifest
digest in the lowered source alongside the original Python bytes.
The ordinary single `result`
can opt into a [managed codec](../../runbooks/ordinary-yaml.md#pass-an-ordinary-json-result-by-name)
with `output_codec`. YAML lowers the normalized codec descriptor to the
existing Python declaration and shares the ordinary object plan, dispatch,
artifact verification and decoding. Ordinary local SQLite run/resume supports
explicit trusted pickle with or without placement. Packaged custom codecs
require unconfigured SQLite.

```sh
cargo test --offline --locked -p flow-core -p flow-frontends \
  --test ordinary_named --test ordinary_yaml --test asset_authoring -- --include-ignored
```

The test constructs the actual Python SDK Definition using local `python3`
and checks full Definition equality, including both codec declarations and
the exact `producer.right → consumer.payload` edge. It also checks malformed
or missing slots, sibling and same-spelled asset-port substitutions, and
the unchanged scalar/asset parser boundaries. Neither task body runs.

#### Retaining one reviewed YAML named construction

The private `trusted_builder` example's `build-reviewed-named-yaml` mode
exercises construction after lowering. Its owner-provisioned review file
pins the original Python byte digest, the implementation fingerprint, the
exact builder environment ID and the Definition-owned output/input ports.
The operator must supply that file through the trusted side of the fixture,
independently of both authoring inputs. Neither a YAML digest nor an equal
SDK Definition is compile approval.

The fixture checks the candidate bytes and the reviewed interpreter and
environment before authorizing compilation. It captures those same Python
bytes, uses the existing source/environment-scoped trusted-compile approval,
and observes the supervised builder exit. The Python proposal witnesses the
implementation fingerprint, callable selectors, output declarations and
consumer keyword; it deliberately declares a different DAG and selects the
`left` slot. The committed Definition comes from the reviewed YAML, which
selects `right`. The construction request records the YAML digest and the
review. The retained source map names the Python capture but does not reuse
the Python DAG's call-site spans for the YAML graph or claim that the YAML
bytes were captured.

The same `named-plan` reader reopens the exact committed cut and ports without
either original file. It verifies the retained Python capture, compile
approval and environment, and still reports the import-free launch
environment mismatch. The fixture never requests task admission, never runs
either body, and does not change the installed YAML route.

Run with a private target and the exact
[reviewed interpreter](../../../contracts/python-builder-interpreter.json):

```sh
scratch=$(mktemp -d /tmp/opencode/named-yaml.XXXXXX)
CARGO_TARGET_DIR="$scratch/target" CARGO_PROFILE_DEV_DEBUG=0 CARGO_INCREMENTAL=0 \
  cargo build --offline --locked -j 2 -p flow-cli -p flow-runtime -p flow-store \
  --bin flow --example trusted_builder --example execution_policy
RF_NAMED_YAML_TARGET="$scratch/target" \
  RF_NAMED_PLAN_PYTHON=/absolute/path/to/reviewed/python TMPDIR="$scratch" \
  python3 -B tools/project.py test-tools --case \
  test_named_yaml_construction.NamedYamlConstruction.test_retained_yaml_graph_binds_exact_reviewed_implementation
```

The frozen fixture review is deliberately exact: changes to the reviewed
Python bytes, built-in SDK/builder dependencies, or the builder profile may
require a fresh independent review. Do not regenerate the pins from the
candidate under test.

#### Related SDK checks

The focused tests exercise real SDK construction, checked planner lowering
and the bounded private SQLite journey:

```sh
python3 -B tools/project.py test-tools --module test_named_output_authoring.py
cargo test --offline --locked -p flow-core --test ordinary_named -- --ignored
RF_NAMED_PLAN_PYTHON=/absolute/path/to/reviewed/python TMPDIR=/tmp/opencode \
  CARGO_BUILD_JOBS=2 python3 -B tools/project.py test-tools --module test_named_plan_construction.py
```

The construction probe needs the interpreter from
[`python-builder-interpreter.json`](../../../contracts/python-builder-interpreter.json)
and a private workspace on the retained builder profile's filesystem. It
checks both sibling selections from separately compiled Definitions. This
is evidence for the authoring/planning part of the named R32-A adjustment;
installed execution and R32-S06 atomic acceptance and metadata replay are
separate checks.

### Local preview deployment recovery

Use `flow recovery-status --db PATH` to read the current deployment, then
`flow recovery-deactivate --db PATH --expect-incarnation ID` to fence its
metadata. Deactivation does not physically stop a running task body or fence
an independently writable copy.

For SQLite, `flow recovery-copy --db PATH --target-db FRESH --expect-incarnation
ID` takes an inactive source and leaves the target inactive. Use
`flow recovery-validate --db FRESH --expect-incarnation ID` to verify the
inactive target and `flow recovery-activate --db FRESH --expect-incarnation ID`
to activate it deliberately under a fresh incarnation. Copy, validation and
activation accept `--artifact-root ABS` to verify retained local artifact
references; copying the database does not copy artifact bytes. For PostgreSQL,
use `--postgres` instead of `--db PATH`, with the trusted local
`RUSTFLOW_POSTGRES_DSN` configuration. `recovery-copy` is SQLite-only.

The matching SDK functions are `recovery_status`, `recovery_deactivate`,
`recovery_copy`, `recovery_validate` and `recovery_activate` in `flow_sdk.local`.
They return the same version-1 report as the CLI: `version`, `namespace`,
`incarnation` and `active`. Status can show either active state; successful
deactivation, copy and validation report inactive, while activation reports the
fresh active incarnation. An unusable mutation acknowledgement does not prove
non-commit. Inspect status on the affected database (the target for copy) before
taking further action. Neither the CLI nor the SDK automatically retries.

### Inbox reconciliation

On Linux, the Python SDK calls the installed `flow` executable to reach the
[one-request inbox service](runtime.md#sqlite-materialization-inbox-destination).
It sends only the exact hold selector, never a receipt, actor, or database path.
The service derives authority from the authenticated session and verifies the
original delivery before resolving the hold.

```python
from flow_sdk import (
    InboxHoldSelector, ReconciliationUnknown,
    inbox_reconciliation_history, reconcile_inbox,
)

selector = InboxHoldSelector(namespace, incarnation, run, revision, task,
                             attempt, int(hold_generation))
try:
    reconcile_inbox(socket_path, server_uid, selector)
except ReconciliationUnknown:
    # Use an authorized read-only view of the native database.
    record = inbox_reconciliation_history(native_db, run, revision, task)
    # Check the retained authority and original attempt/generation. None is
    # not proof that no decision committed, and is not authorization to retry.
```

Both functions accept an optional `native_executable` path. Use only a trusted
installation. The stock local preview wheel ships `reconcile_inbox`,
`seal_non_start`, `inbox_reconciliation_history`, `dispatch_seal_history` and
`InboxHoldSelector` from `flow_sdk`; its `flow` console provides the matching
SQLite services and reads (see
[settling a held inbox delivery](../../runbooks/local-preview.md#settle-a-held-inbox-delivery)). A definitive service refusal raises `NativeCommandError`.
Transport failures after possible submission, timeouts, and unusable mutation
responses raise `ReconciliationUnknown`; the SDK does not resubmit. History is
a separate read-only call and does not provide mutation or repeat authority.

### Assessed inbox stop

Call `stop_and_release_inbox(stop_socket, server_uid, selector)` with the same
`InboxHoldSelector` type but the [separately authorized stop endpoint](runtime.md#assessed-inbox-stop-and-exclusion-release).
Success means exclusion was released, not that the executor never started or
that another attempt is permitted. `InboxDeliveryWon` leaves the hold in place
for separate reconciliation. `INBOX_RELEASE_ROUTE_REFUSED` (a plain
`NativeCommandError`) is definite: the hold's route, such as a gated original,
never takes an assessed release, and nothing was written. For `InboxReleaseUnknown`, use
`inbox_release_history(native_db, run, revision, task)` and compare the recorded
authority, attempt and generation. Missing history does not establish that the
inbox stop failed. The SDK never automatically resubmits or switches actions.

### Sealing a dispatch gate

On Linux, call `seal_non_start(seal_socket, server_uid, selector)` with an
`InboxHoldSelector` and the [dedicated seal endpoint](runtime.md#non-start-seal-authorization).
`DISPATCH_SEAL_DENIED`, `DISPATCH_SEAL_REFUSED` and
`DISPATCH_SEAL_REFUSED_GATE_AUTHORIZED` raise a definite `NativeCommandError`:
nothing was written. On `DispatchSealUnknown`, use
`dispatch_seal_history(native_db, run, revision, task)`
through an authorized SQLite read path and compare the retained authority and
original hold. Neither an absent audit nor an ambiguous response justifies an
automatic retry. A committed seal leaves exclusion and repeat eligibility unchanged.

The SDK has no separate ordered-delivery helper. `flow capture ordered-deliver`
and `append-inbox-record --grouped` pass the bundled engine's status and
diagnostic through unchanged. A definite native order refusal exits 7 with
`flow-local: ORDERED_<REASON>: ordered delivery refused before any write`,
and no report. Only exit 2 with `inbox delivery not confirmed` is
unconfirmed ([PostgreSQL runbook](../../runbooks/postgres-preview.md#deliver-a-stock-landing-to-the-fixed-local-inbox)).

### Recording non-start replacement eligibility

On Linux with SQLite, use the separately provisioned
[eligibility endpoint](runtime.md#non-start-replacement-decision-authorization).
The SDK sends only the selector. The service supplies and checks the full grant.

```python
from flow_sdk import (
    EligibilityUnknown, NonStartEligibilitySelector,
    non_start_eligibility_history, record_non_start_eligibility,
)

# original_hold is an InboxHoldSelector for the exact sealed attempt.
selector = NonStartEligibilitySelector(
    original_hold, replacement_run, replacement_revision, replacement_task,
)
try:
    record_non_start_eligibility(socket_path, server_uid, selector)
except EligibilityUnknown:
    record = non_start_eligibility_history(
        native_db, original_hold.run, original_hold.revision, original_hold.task,
    )
    # Compare authority, attempt, hold generation, and the named replacement.
    # A missing record is not authorization to retry.
```

Success acknowledges either a newly recorded decision or an exact retained
decision. It does not transfer exclusion or grant dispatch authority. History
requires a separate authorized read path and does not report claimability.
The SDK never retries recording or reads history automatically.

### Recording and inspecting deliberate repeat

On Linux with SQLite, use the [separate repeat audit endpoint](runtime.md#deliberate-repeat-operator-grant).
The SDK sends only the exact selector; the server-owned grant supplies the
explicit acceptance of possible overlap and duplicate effects.

```python
from flow_sdk import (
    DeliberateRepeatSelector, DeliberateRepeatUnknown,
    deliberate_repeat_history, record_deliberate_repeat,
)

# original_hold is the InboxHoldSelector for the exact held attempt.
selector = DeliberateRepeatSelector(
    original_hold, replacement_run, replacement_revision, replacement_task,
)
try:
    record_deliberate_repeat(socket_path, server_uid, selector)
except DeliberateRepeatUnknown:
    record = deliberate_repeat_history(
        native_db, original_hold.run, original_hold.revision, original_hold.task,
    )
    # Compare the retained authority, hold, and replacement. Do not retry automatically.
```

Success acknowledges a new or retained audit, not a permit. The SDK does not
retry or read history automatically; a missing audit does not authorize retry.

```python
from flow_sdk import deliberate_repeat_history

record = deliberate_repeat_history(native_db, original_run, original_revision, original_task)
```

Supply an authorized SQLite database path and the **original** invocation, not
the replacement. The SDK calls the trusted `flow recovery deliberate-repeat`
read path (`native_executable` can select a specific installation). It returns
the retained record, including the original hold, the operator and reason, the
named replacement, and the explicit acknowledgment of possible overlap and
duplicate effects. `None` means no retained decision was found for that selector;
read failures are not reported as `None`.

The record is historical, not a claimability check or proof that the original
operation stopped. The read does not record a decision, release exclusion, or
authorize or dispatch a replacement.

### Recording and reading write-once recovery audits

On Linux with SQLite, `reconcile_combined_consumption` sends the exact original
hold selector to a deployment-owned private Unix socket. The server, not the
SDK, supplies the grant, original-output provenance, and inbox evidence. A
confirmation (`None` on return) does not grant dispatch or repeat authority.
If the call raises `CombinedReconciliationUnknown`, inspect
`combined_reconciliation_history` by original invocation and compare the
retained deployment, attempt, and hold generation. A history miss does not
prove non-commit. Do not retry automatically.

On Linux with SQLite, `record_once_recovery` sends only the exact hold and
replacement selector to the [one-shot audit endpoint](runtime.md#recording-a-write-once-recovery-audit).
The private grant supplies the action, actor, reason, full scopes, and the
retained non-start seal or explicit repeat-risk acceptance.

```python
from flow_sdk import OnceRecoverySelector, OnceRecoveryUnknown, once_recovery_history, record_once_recovery

# original_hold is an InboxHoldSelector identifying the original attempt.
selector = OnceRecoverySelector(original_hold, replacement_run, replacement_revision, replacement_task)
try:
    retained = record_once_recovery(socket_path, server_uid, selector)
except OnceRecoveryUnknown:
    audit = once_recovery_history(native_db, original_hold.run, original_hold.revision, original_hold.task)
    # Compare the authority, original attempt and hold generation, and named replacement.
```

The return value is `False` for a fresh audit and `True` for exact retention.
Both are acknowledgments, not permission to reserve or dispatch a replacement.
A lost or malformed reply does not establish non-commit. The SDK never
retries or reads history automatically; even a confirmed history miss is not
permission to retry.

`once_recovery_history(native_db, run, revision, task)` reads the retained
SQLite audit by the **original** invocation. It returns the exact original
hold, named replacement, operator decision, and either the linked non-start
seal or the explicit acknowledgment of possible overlap and duplicate effects.
Only a confirmed miss returns `None`; read failures and malformed replies
raise. The audit can remain visible after use. This lookup is passive: it
neither checks a live hold nor authorizes a retry.

### Reading combined reconciliation history

`combined_reconciliation_history(native_db, run, revision, task)` reads one
retained Linux SQLite audit by its original invocation through the read-only
CLI. It returns the original hold and write scopes, decision authority, both
evidence halves, and the recorded digests and generations. A confirmed miss
returns `None`; read errors and malformed responses raise. The SDK checks the
response shape and exact selector but does not verify destination finality or
read artifact bytes. This lookup does not replay a decision or grant retry
authority.

### Discovering live recovery holds

Use `list_recovery_holds` to scan live SQLite reservations in generation order.
`limit` bounds reservations scanned per call (1–256), not the number of holds.
An active reservation counts toward `scanned` but does not appear in `holds`.
Continue with the decimal-string `next`, even after an empty page, and stop
only when `next` is `None`. Start without `after` for a fresh sweep: the cursor
is neither a snapshot across calls nor a change watermark.

```python
from flow_sdk import inspect_recovery_hold, list_recovery_holds

after = None
while True:
    page = list_recovery_holds(native_db, limit=64, after=after)
    for summary in page["holds"]:
        details = inspect_recovery_hold(native_db, **summary["invocation"])
        if details is not None:
            # Use the freshly inspected summary, namespace, and complete scopes.
            print(details)
    after = page["next"]
    if after is None:
        break
```

Inspection matches the exact run, revision, and task. It reads the current
hold, which may have changed or disappeared since listing. `None` is a
confirmed miss; read failures and invalid native responses raise instead.
Both calls are read-only. Neither gives dispatch authority, proves a prior
operation stopped, nor substitutes for historical audit reads.

### Recording and inspecting keep-held and abandon decisions

On Linux with SQLite, use the separately provisioned
[held-resolution endpoint](runtime.md#held-resolution-operator-grant).
The SDK sends one exact `InboxHoldSelector`; the endpoint's grant, not the
selector, chooses the action and supplies the actor, reason, and full scopes.

```python
from flow_sdk import HeldResolutionUnknown, held_resolution_history, record_held_resolution

try:
    record_held_resolution(socket_path, server_uid, selector)
except HeldResolutionUnknown:
    audits = held_resolution_history(native_db, selector.run, selector.revision, selector.task)
    # Compare the retained decision to the grant; do not automatically retry.
```

Success acknowledges a new or exact retained audit. Neither action releases
exclusion or grants dispatch authority. The SDK does not automatically retry
or read history, and a missing audit is not permission to retry.

```python
from flow_sdk import held_resolution_history

audits = held_resolution_history(native_db, original_run, original_revision, original_task)
```

Supply an authorized SQLite database path and the **original** invocation.
The SDK calls the trusted `flow recovery held-resolutions` read path; use
`native_executable` to select a specific installation. It returns at most two
records, in audit generation order: `keep_held`, `abandon`, or both. Neither
action releases exclusion; `abandon` also blocks replacement for that hold.
Each record includes the recorded authority, actor, reason, and hold details
(original attempt and exact write scopes). `audit_generation` orders the decisions;
`hold.summary.generation` identifies the original reservation. Both are strings.

An empty list means no audits were found for that invocation. Read failures
raise `NativeCommandError`; an unusable response raises `ValueError`. The SDK
history call does not record either action or change exclusion. History is not permission
to execute or repeat, a check of current claimability, or proof that the prior
operation physically stopped.
