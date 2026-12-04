# Local typed config: private authoring-to-worker probe

This is a source-only slice of [r3.2 §8.6](../architecture/r3.2/REVISED-PLAN.md#86-resources-io-configuration-and-integrations)
(R32-M4-02), not a public SDK syntax, plan schema, native launch route, or full
S17 acceptance. It runs one ordinary synchronous Python task, using a private
entry into the existing one-request worker and its ordinary scalar executor.

```python
from flow_sdk.local import task

@task
def work(
    *,
    batch_size: ("i64", "RUSTFLOW_CONFIG_BATCH_SIZE"),
    token: ("secret_utf8", "RUSTFLOW_SECRET_CONFIG_TOKEN"),
):
    assert type(batch_size) is int
    assert type(token) is str and token
    return batch_size > 0
```

The private producer `flow_sdk._local_config._encode_plan(source)` checks the
one-task module without executing it or reading environment values. It emits
one bounded JSON frame on the existing worker framing:

```text
{version: 1, source: <exact source text>, task: "work", config: {
  batch_size: {type: "i64", env: "RUSTFLOW_CONFIG_BATCH_SIZE"},
  token: {type: "secret_utf8", env: "RUSTFLOW_SECRET_CONFIG_TOKEN"}
}}
```

The fixed entry, `flow_sdk._local_config_worker`, independently lowers that
source and checks the task and both reference descriptors before reading
provisioning. It only reads the two fixed worker-environment names through
this binding, not a caller-selected environment key. Neither value belongs in
source, stdin, or argv. The trusted launcher separately supplies the values to
the one-shot **child** environment. `batch_size` must be a canonical ASCII
signed 64-bit integer; `token` must be nonempty strict UTF-8 of at most 4096
bytes, with no normalization. The body receives `int` and `str` keyword
arguments. Valid declarations with missing or invalid worker provisioning
return the fixed ordinary `failed` reply before module initialization or body
entry; malformed, mismatched, or unsupported requests produce no reply and
exit 2. Ordinary body exceptions produce the same fixed `failed` reply without
exception text. As with the ordinary worker, stdout and stderr are discarded
before the source runs.

Only types and reference names are included as configuration metadata. The
worker emits an ordinary scalar reply, not a configuration echo, credential
digest, or log; this probe does not write native receipts. Provisioning may
change without changing the source or plan, so this establishes no
value-sensitive reuse or reproducibility. Trusted task code can read and
deliberately disclose the values (including via output derived from them);
this is not a sandbox or an information-flow guarantee. Do not author secret
literals in retained source. No provider registry or secret storage is added.

## Exact integration seam

Stock local planning still rejects these parameters; the stock worker will
not accept the extra metadata (or reinterpret it as predecessor inputs).
The native ordinary direct launcher clears the child environment and fixes the
worker module to `flow_sdk._local_worker`. The older workspace secret-message
protocol is not consumed by that entry. Sending values in the current native
plan or ordinary `inputs` would put them on the wrong side of the provenance
boundary.

To compose this on native SQLite, the coordinator must choose how the retained
source, task, and exact reference metadata are bound to the ordinary
invocation and admitted child. The launcher needs a reviewed opt-in selecting
the fixed config worker and provisioning only its two named values
independently of authored source and of the request. Keep the existing
environment clearing for stock routes. Decide whether known pre-body config
failure uses the ordinary failed receipt or a distinct setup reason; malformed
exchange must not manufacture retry authority. Then verify native receipts and
passive reopen without worker provisioning. No shared schema, stock worker,
or launch change is made by the probe.

## Focused check

```sh
PYTHONPATH=python python3 -B -m unittest -v \
  tools.tests.test_local_config_reference tools.tests.test_local_plan_sdk
```

The test provisions a random synthetic credential only in the isolated source
worker's environment, executes the annotated task through the ordinary
executor, and checks exact replies, body-entry witnesses, and absence of the
sentinel in the frame and captured output. It also checks unprovisioned,
invalid, mismatched and stock-route refusals. It does not demonstrate native
persistence, installed behavior, shared launch, retries, or resource lifecycle.
