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
plan. The ready consumer reads the original accepted configuration value,
held inline in the engine database, not new caller values.

This cut is for unconfigured Python SQLite `run` and exact `resume` only.
YAML, PostgreSQL, deferral, retained launch and linked execution
do not accept the option. Ordinary object-plan restrictions still apply,
including no assets, deadlines or `all_done`. First-class graph literal dispatch
and environment/secret references remain separate work.

## Definition handoff (development only)

`DAG.definition` names Python implementations by module and qualified name
and declares tagged bindings, ports and output contracts. Stock `local.run`
accepts a path to a statically checked source module, not that Definition or
a factory, and the wheel does not ship `flow_sdk.authoring`. General
Definition execution, merge conflicts/source locations (R32-S19), resources,
YAML, PostgreSQL and secret/environment lookups are not covered here.

### Exact ordinary-source handoff

[`_ordinary_definition.py`](../../python/flow_sdk/_ordinary_definition.py)
checks a passive `DAG.definition` proposal against one complete ordinary plan:
`configuration.result → consume.config`, with both tasks declaring required
default JSON v1 outputs. It uses `ConfigSnapshot` and the existing literal
lowerer, then validates the entire source. It reconstructs the expected
proposal with the same `DAG` emitter and never imports or evaluates the supplied
source. It checks the whole proposal, not just the edge: alternate
implementations, outputs, resources, policies and extra sections refuse. The
synthetic module and policy/environment labels are proposal vocabulary, not
proof that the worker imported that module or satisfied a runtime policy. A
consumer without the JSON v1 output declaration is intentionally **not**
admitted by this projection. Omitted config continues to use the unchanged ordinary path.

Keep the canonical proposal for authoring provenance. Keep the returned worker
source as-is for the ordinary SQLite `run` and exact `resume`, supplying a
private CAS but **not** `--config` a second time. The proposal identifies the
source after config lowering and before annotation; the returned source adds a
comment with `sha256:` plus SHA-256 over the canonical proposal prefixed by
`rustflow/local/ordinary-config-definition/v1\0`. Canonicalization uses sorted
JSON object keys, compact separators, and ASCII escapes; arrays keep their
order. The ordinary worker verifies the complete annotated source and task
entries. The native plan revision pins those bytes, including the proposal
digest; `resume` refuses changed source, changed config, or an omitted
annotation with `ENGINE_RESUME_MISMATCH` before dispatch. Neither the factory nor the proposal is needed for recovery.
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

## Execution path and pins

The SDK appends one `@task(output_codec="json")` function named
`configuration` that returns the checked values as a dict, with the snapshot
identity in a comment. A configured run takes the execution engine like any
plain run: the configuration task's accepted output is the engine's inline
JSON value, and the consumer receives it through the ordinary
`inputs={"config": "configuration"}` binding. The task does not parse JSON or
open an artifact.

The plan revision covers the lowered source, so a different valid snapshot is
another plan revision and `resume` refuses it with `ENGINE_RESUME_MISMATCH`
before any claim; an equivalent snapshot reproduces the source byte for byte.
Exact resume completes only the ready consumer and keeps the original run,
revision, attempt and configuration receipt. Passive `flow inspect` reads the
identical report without the source, the snapshot or the artifact root. The
value is stored inline in the engine database, not in the artifact root.

## Focused checks

```sh
python3 -B tools/project.py test-tools --module test_local_typed_config.py

# Verify the matching wheel/source manifest first. Use its stock CPython ABI.
TMPDIR=/tmp/opencode /path/to/python -E -s -B \
  tests/installed/ordinary_typed_config_cli.py /absolute/path/to/preview.whl
TMPDIR=/tmp/opencode /path/to/python -E -s -B \
  tests/installed/ordinary_typed_config_sdk.py /absolute/path/to/preview.whl
# The handoff uses this checkout's SDK for the source-side authoring step only.
# Its fresh installed subprocesses use -I and never import that SDK.
TMPDIR=/tmp/opencode /path/to/python -E -s -B \
  tests/installed/ordinary_definition_handoff.py /absolute/path/to/preview.whl
```

The installed checks use clean venvs with no network or source SDK imports
and run on SQLite. All three are maintained qualification journeys.
