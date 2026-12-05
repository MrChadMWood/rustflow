# Ordinary nonsecret typed configuration: installed SQLite example

This isolated [M2-02](../../contracts/work-items.json) example uses the
[ordinary task lifecycle](../architecture/r3.2/REVISED-PLAN.md#61-one-task-lifecycle)
to pass immutable configuration data. It is not a new SDK API, a CLI/YAML
config option, a registry, or complete definition-generation acceptance.
The lowerer lives with the installed fixture, not in the wheel.

The author explicitly supplies nonsecret literals in a Python text file:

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

## Follow-up integration seam

The public `flow_sdk.local.run` and `resume` accept a source path, not a typed
snapshot. A narrow first-class SDK seam, to settle with the local Python
execution authoring owner, is:

- Add an optional keyword-only `config` to both functions, taking a checked
  immutable nonsecret snapshot, not a dictionary of unresolved references.
  A config-specific module owns checking and deterministic lowering; the three
  fixture fields are an example schema, not reserved RustFlow config keys.
- Forward the snapshot through `_run_request` to `_execution_request`. Refuse
  unsupported combinations there before invoking native code: this first cut
  is Python `run`/exact `resume` with unconfigured SQLite and an explicit
  private `artifact_root` only. Also reject `config` plus `deferral` at the
  public entry points before selecting the sidecar.
- Lower in memory between `_read_source` and `_plan` in the Python
  `_execution_plan` path. Apply the existing source/frame limits to the
  **complete lowered source** and run the same task, collision, object and route
  checks as today. Do not generate a second plan file or add a config field to
  the native plan. When `config` is absent, pass the original source unchanged.
- Keep the consumer binding and the producer's JSON v1 contract in the
  ordinary graph. Equivalent snapshots and unchanged consumer source must
  yield the same plan bytes on `run` and `resume`; different snapshots must
  hit the existing native exact-plan refusal. Do not read any ambient fallback
  on resume or substitute live config for an accepted receipt.

A future CLI flag would parse a snapshot and forward it through the same
`_run_request` in `_local_cli.py`; it is not required for the SDK cut. YAML,
first-class graph literal dispatch, linked execution, environment/secret
references and native lifecycle changes are outside this seam.

## Focused checks

```sh
python3 -B -m unittest discover -v -s tests/installed -p test_ordinary_typed_config.py

# Verify the matching wheel/source manifest first. Use its stock CPython ABI.
TMPDIR=/tmp/opencode /path/to/python -E -s -B \
  tests/installed/ordinary_typed_config.py /absolute/path/to/preview.whl
```

The installed check creates a clean venv with no network or source SDK imports.
It exercises only ordinary unconfigured SQLite with the existing local CAS
and fixed JSON v1 codec. It does not add a maintained qualification target.
