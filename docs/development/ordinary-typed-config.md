# Ordinary nonsecret typed configuration on SQLite

The [M2-02](../../contracts/work-items.json) CLI and SDK accept a checked
nonsecret snapshot on `run` and `resume`. Both use the
[ordinary task lifecycle](../architecture/r3.2/REVISED-PLAN.md#61-one-task-lifecycle),
not a configuration service or a separate scheduler.

## CLI usage

Write `config.json` as a UTF-8 JSON file containing exactly these two
objects:

```json
{
  "schema": {"enabled": "bool", "count": "int", "label": "str"},
  "values": {"enabled": false, "count": -9007199254740993, "label": "Café"}
}
```

Use the trusted `dag.py` shown below, with a task input from `configuration`:

```sh
mkdir -m 700 cas
flow run dag.py --db run.sqlite --artifact-root cas --config config.json --max-attempts 1
flow resume dag.py --db run.sqlite --artifact-root cas --config config.json
flow inspect --db run.sqlite
```

`--max-attempts 1` is optional; here it makes the first command exit 1 with
only the configuration producer accepted. The CLI reads one regular file of
at most 48 KiB. Duplicate members, repeated `--config`, unknown schema type
names and values that fail the SDK checks below are refused. Use only
intentionally nonsecret literals. A string is taken literally, not expanded
or treated as an environment reference.

Keep the original Python source, database, private artifact store, and
semantic snapshot for resume. The JSON file path, whitespace, key order and
equivalent JSON escapes do not affect the pin. A changed typed value does
not resume the run. `inspect` needs only the database. Omitting `--config`
does not discover a configuration file or change the ordinary execution path.

## SDK usage

In the launcher, construct and pass the exact snapshot:

```python
from flow_sdk.local import LocalRunIncomplete, run
from flow_sdk.local_config import ConfigSnapshot

snapshot = ConfigSnapshot(
    {"enabled": False, "count": -9007199254740993, "label": "Café"},
    schema={"enabled": bool, "count": int, "label": str},
)
try:
    run("dag.py", "run.sqlite", config=snapshot, artifact_root="cas", max_attempts=1)
except LocalRunIncomplete as cut:
    assert cut.report["tasks"]["consume"]["status"] == "pending"
```

Use an existing owner-only (`0700`) directory on persistent local storage as
`artifact_root`. In the trusted DAG source, use the normal task input syntax:

```python
from flow_sdk.local import task

@task(inputs={"config": "configuration"})
def consume(config):
    if config["enabled"] is False and config["label"]:
        return config["count"]
    return 0
```

In a later process, reconstruct the same semantic snapshot and call
`resume("dag.py", "run.sqlite", config=snapshot, artifact_root="cas")`. Reuse
the same original DAG source and CAS. Use the usual `inspect("run.sqlite")`
without the snapshot, source, or CAS for passive report reads.

`ConfigSnapshot` copies plain schema and value dictionaries with the same
1–16 keys. Keys are ASCII identifiers of at most 64 characters; the example
keys are not reserved. Schema entries must be exactly `bool`, `int` or `str`.
Integers must be signed 64-bit; strings must be strict UTF-8 and at most 256
bytes, with no Unicode normalization. There is no coercion: `False` does not
match `int`, and `"1"` is not converted to `1`. The checked values are immutable
and key order does not affect their identity. `snapshot.identity` is `sha256:`
plus SHA-256 over `rustflow/local/config-snapshot/v1\0` (NUL terminated) followed
by compact sorted-key UTF-8 JSON without ASCII escaping. It is not the native
plan or blob digest.

**Supply only intentionally nonsecret values.** Configuration values are
retained in generated source and the accepted JSON object; the SDK cannot
tell whether a valid string was copied from a secret. There is no environment
lookup, default resolution, interpolation, or secret injection.

The SDK appends an ordinary JSON v1 task named `configuration` in memory
before validating the complete module. Do not define or import another
`configuration` binding. The normal source (64 KiB), plan frame (512 KiB),
task (64) and graph constraints apply including the generated task. No second
plan file or native config field is written. Omitting `config` leaves the
ordinary source and request unchanged. Native exact resume refuses different
checked values before claims; equivalent snapshots recreate the exact lowered
plan. The pending consumer reads the original accepted receipt's object, not
new caller values. Under SQLite, if the pinned bytes are substituted, the
existing staging check records a durable `input_read` failure without
invoking the consumer or accepting a consumer receipt.

This cut is for unconfigured Python SQLite `run` and exact `resume` only.
YAML, PostgreSQL, placement, deferral, retained launch and linked execution
do not accept the option. Ordinary object-plan restrictions still apply,
including no assets, deadlines or `all_done`. First-class graph literal dispatch
and environment/secret references remain separate work.

## Checked Definition/factory example (development only)

[`ordinary_typed_config_definition.py`](../../tests/installed/ordinary_typed_config_definition.py)
is a source-side example of a trusted factory, not a new config API. It builds
a `DAG.definition` proposal for one `configuration.result → consume.config`
edge. The factory takes the same checked `ConfigSnapshot` as the SDK. It uses
the SDK's existing literal producer lowering against one fixed fixture module,
validates the whole resulting source, and declares the two functions without
running either body. It checks the Definition's tagged snapshot identity,
producer/consumer bindings and lowered-source hash against the ordinary plan.
Reordering the input fields yields the same proposal and plan. A proposal
paired with different checked values is refused at the factory handoff.

The installed process uses only the original, unmodified `dag.py` and the
checked snapshot via `local.run`. The first invocation stops after accepting
the JSON v1 producer. The CLI refuses a changed valid snapshot without changing
the database or CAS or running the consumer. A fresh installed SDK process
reconstructs the equivalent snapshot and exact lowered plan and resumes without
the factory or Definition. The original run revision, JSON bytes and producer
receipt are preserved. A second resume performs no additional attempt and
passive `inspect` works after removing the source and disconnecting the CAS.

The interface gap is at submission, not config validation: `DAG.definition`
names Python implementations by module and qualified name and declares tagged
bindings, ports and output contracts. Stock `local.run` accepts a path to a
statically checked source module, not that Definition or a factory. The wheel
does not ship `flow_sdk.authoring`. The example checks one matching edge and
source pin; it does not translate the whole Definition (even the consumer's
output is declared JSON in the proposal but returned inline in the local run).
The proposal's source hash is not a retained native Definition identity. A
supported bridge needs a checked lowering of implementations, bindings and
output contracts with retained generated Definition/source provenance; resume
must select original retained evidence, not run a current factory. General
Definition execution, merge conflicts/source locations (R32-S19), resources,
YAML, PostgreSQL and secret/environment lookups are not covered here.

### Exact ordinary-source handoff (development only)

[`_ordinary_definition.py`](../../python/flow_sdk/_ordinary_definition.py)
checks a passive `DAG.definition` proposal against one complete ordinary plan:
`configuration.result → consume.config`, with both tasks declaring required
default JSON v1 outputs. It uses `ConfigSnapshot` and the existing literal
lowerer, then validates the entire source. It reconstructs the expected
proposal with the same `DAG` emitter and never imports or evaluates the supplied
source. It checks the whole proposal, not just the edge: alternate
implementations, outputs, resources, policies and extra sections refuse. The
synthetic module and policy/environment labels are proposal vocabulary, not
proof that the worker imported that module or satisfied a runtime policy. The
older example's inline scalar consumer is intentionally **not** admitted by
this projection. Omitted config continues to use the unchanged ordinary path.

Keep the canonical proposal for authoring provenance. Keep the returned worker
source as-is for the ordinary SQLite `run` and exact `resume`, supplying a
private CAS but **not** `--config` a second time. The proposal identifies the
source after config lowering and before annotation; the returned source adds a
comment with `sha256:` plus SHA-256 over the canonical proposal prefixed by
`rustflow/local/ordinary-config-definition/v1\0`. Canonicalization uses sorted
JSON object keys, compact separators, and ASCII escapes; arrays keep their
order. The ordinary worker verifies the complete annotated source and task
entries. The native plan revision pins those bytes, including the proposal
digest, and rejects changed source, changed config, or an omitted annotation
before dispatch. Neither the factory nor the proposal is needed for recovery.
This is a checked source handoff, not a native retained Definition or a
signature authenticating the author.

**Why stock Definition submission stays disabled.** The wheel builder
(`tools/build_local_preview.py`, `PYTHON_MODULES` and `PREVIEW_INIT`) omits
`authoring.py` as well as its lazy dependencies `blueprint.py` and `_manifest.py`.
Copying the checkout initializer would also bring in `client.py` and its native
command surface. More importantly, `child::verify_declarations` in the ordinary
runner validates source and ordinary task entries, not a common Definition
record. The common `workflow::validate_definition` requires a native record
and `OperationalProfile`; it does not validate that an ordinary worker will run
the body represented by a proposal. Unconfigured SQLite resume checks the
retained ordinary plan, not a common Definition or an attempt's runtime
environment; the environment report describes the original launch only.
Shipping declarations alone would not solve these gaps. Before enabling direct
installed Definition submission, the installed producer and validator must
agree on supported contracts and bind the verified Definition, exact worker
implementation, and applicable runtime provenance to retained execution
evidence. Do not derive those from caller labels or re-run the factory on
resume.

### Private original-attempt provenance fixture

The native `exact_definition_worker_and_original_receipt` fixture joins one
checked two-task Definition projection to the original `configuration`
attempt. Its trusted source-side setup retains the canonical proposal and exact
ordinary plan frame. The private launcher measures the approved ordinary
JSON worker SDK code in a fresh owner-controlled CPython 3.14 venv, separately
from the proposal's synthetic environment and policy labels. The owner
registers the worker for that runtime. Before calling the ordinary runner's
worker exchange, the fixture requires the exact frame, verifies the native
retained graph and object contract, checks the registered worker incarnation,
and uses native renewal to check the complete live fence. Changed worker code,
a different worker incarnation, and a substituted attempt refuse. The same
ordinary executor and acceptance code then commit the exact JSON output.

The fixture retains the Definition digest, exact plan-frame digest, checked
worker identity and full native fence in a private scratch file written before
dispatch. It is owner evidence, not a new SQL record. After reopening the
database, independently valid changed implementation and config plans (and
unmarked source) fail both the frame comparison and native plan verification.
The passive read joins the owner record to the original native receipt by
attempt and compares the whole fence. It works after removal of the venv,
proposal, plan files and CAS. The consumer remains pending and no work is
repeated. Removing the artifacts does not establish their continued availability.

The fixture trusts its private scratch, source checkout and system Python
installation. It does not authenticate caller-supplied Definition JSON, protect
a same-UID deployment from hostile code, or attest the full interpreter
environment. Stock SQLite still does not admit a common native Definition or
retain per-attempt Definition/runtime provenance. A supported installed path
needs an authenticated builder and launch owner, a checked mapping from the
common Definition and approved environment/implementation to the ordinary
plan, and a native store contract that records the attribution under the
exact live fence before dispatch and carries it through receipt replay and
restore. A missing or uncertain attribution write must not permit dispatch.
The fixture's private file is not that store contract. The stock wheel and
CLI/SDK remain unchanged.

Run the source-only harness with cached Cargo inputs. It does not add a
default test target or installed command:

```sh
TMPDIR=/absolute/path/to/private/scratch bash tests/installed/ordinary_definition_native_provenance.sh
```

## Earlier standalone CLI fixture

The fixture-only lowerer is retained for the installed CLI example. It uses
the same ordinary task/result path but is not a CLI configuration option or
input to `ConfigSnapshot`. The author explicitly supplies literals in a Python
text file:

```python
CONFIG = {"enabled": False, "count": -9007199254740993, "label": "Café"}
```

The lowerer parses but never evaluates or imports this file. It accepts one
dictionary assignment (up to 4 KiB of UTF-8 input), with exactly the three
fields above: a Python `bool`, a signed 64-bit Python `int`, and a Python
`str` of at most 256 strict UTF-8 bytes. `False` is not an integer; `"1"` is
not coerced to `1`. Missing, duplicate, unknown or ill-typed fields, calls,
references, and unpacking refuse before writing a plan or invoking the engine.
Diagnostics identify known fields and locations without quoting offered
values. There is no environment lookup, variable interpolation, default
resolution, or secret provisioning. **Values are retained in generated
source and in the accepted JSON object. Only put intentionally nonsecret
values here.** A string validator cannot tell whether an otherwise valid
literal was copied from a secret. The
[worker-provisioned reference probe](typed-config-reference.md) is a separate
development route, not an input to this one.

Validation returns a frozen snapshot of the three immutable values. Its
example ID is `sha256:` plus SHA-256 over
`rustflow/ordinary-typed-config/example/v1\0` (with a NUL terminator) followed
by compact sorted-key UTF-8 JSON without ASCII escaping. Order, comments
and equivalent literal spelling do not change the ID; a value change does,
and text is not Unicode-normalized. This ID is distinct from both the native
plan revision and the accepted object byte digest.

## Existing native path and pins

The helper appends one `@task(output_codec="json")` function named
`configuration` to trusted local Python consumer source. The generated
function returns the three values as a normal dict; its source includes the
example ID. The consumer receives those values using the existing ordinary
binding:

```python
from flow_sdk.local import task

@task(inputs={"config": "configuration"})
def consume(config):
    if config["enabled"] is False and config["label"]:
        return config["count"]
    return 0
```

Do not define or import another `configuration` binding in that module.
Stock source validation checks the full generated module before execution.
The actual path is `flow_sdk.local._task_inputs` → `wire::Task.inputs`
(consumer keyword → producer task name) → native `runner::execute` (verify
predecessor receipt, read the pinned object reference) → `stage_and_exchange`
(verified JSON v1 file staged by consumer keyword) →
`flow_sdk._local_worker._execute` (decode and pass `**inputs`). The task
does not parse JSON or open an artifact. The stock inline `wire::Scalar`
transport supports null, bool and i64, **not strings**. Separately,
`flow_sdk.authoring` can record tagged literal bool/int/text inputs in a
`DAG` Definition, but this installed command does not execute those
Definitions. The example needs neither a new literal wire variant nor a
parallel scheduler.

Retain the exact lowered Python source or reproduce it from the same snapshot
and consumer source for `flow resume`. The native plan digest covers those
source bytes and the graph; the consumer resolves the original producer
receipt and its pinned artifact/codec. A different valid count yields a
different plan source and cannot resume the existing run. Equivalent authoring
reproduces the original source byte for byte. Exact resume completes only the
pending consumer and preserves the original run, revision, attempt and
producer receipt. Passive `flow inspect` then reads the identical report
without either source file or the CAS. In a separate corruption control,
same-size changed JSON at the pinned CAS locator fails at `input_read` before
the consumer body; that is a durable failed stage, **not** a source preflight
refusal or a retry grant.

## Focused checks

```sh
python3 -B tools/project.py test-tools --module test_local_typed_config.py
python3 -B -m unittest discover -v -s tests/installed -p test_ordinary_typed_config.py

# Verify the matching wheel/source manifest first. Use its stock CPython ABI.
TMPDIR=/tmp/opencode /path/to/python -E -s -B \
  tests/installed/ordinary_typed_config_cli.py /absolute/path/to/preview.whl
TMPDIR=/tmp/opencode /path/to/python -E -s -B \
  tests/installed/ordinary_typed_config_sdk.py /absolute/path/to/preview.whl
TMPDIR=/tmp/opencode /path/to/python -E -s -B \
  tests/installed/ordinary_typed_config.py /absolute/path/to/preview.whl
# The Definition example intentionally uses this checkout for authoring only.
# Its fresh installed subprocesses use -I and never import that SDK.
TMPDIR=/tmp/opencode PYTHONPATH="$PWD/python" /path/to/python -s -B \
  tests/installed/ordinary_typed_config_definition.py /absolute/path/to/preview.whl
TMPDIR=/tmp/opencode PYTHONPATH="$PWD/python" /path/to/python -s -B \
  tests/installed/ordinary_definition_handoff.py /absolute/path/to/preview.whl
```

The installed checks use clean venvs with no network or source SDK imports.
They exercise only ordinary unconfigured SQLite with the existing local CAS
and fixed JSON v1 codec. They do not add a maintained qualification target.
