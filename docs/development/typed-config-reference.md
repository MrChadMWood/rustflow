# Local typed config: private SQLite run

For explicitly nonsecret literals on the stock installed route, see the
[ordinary typed-config example](ordinary-typed-config.md). It does not use
this worker-provisioned mechanism.

This is a source-only slice of [r3.2 §8.6](../architecture/r3.2/REVISED-PLAN.md#86-resources-io-configuration-and-integrations)
(R32-M4-02), not public SDK syntax, a shipped launch route, or full S17
acceptance. The private `flow-local` test harness runs one ordinary synchronous
Python task using the existing one-request worker, scalar executor and native
SQLite acceptance.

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
digest, or log. Provisioning may
change without changing the source or plan, so this establishes no
value-sensitive reuse or reproducibility. Trusted task code can read and
deliberately disclose the values (including via output derived from them);
this is not a sandbox or an information-flow guarantee. Do not author secret
literals in retained source. No provider registry or secret storage is added.

## Exact SQLite binding and launch

Stock local planning still rejects these parameters; the stock worker will
not accept the extra metadata (or reinterpret it as predecessor inputs).
Stock direct launch continues to clear the environment and select the ordinary
worker. The test-only variant consumes the exact owner-retained config frame:
the offered bytes must match, and the closed request and reference records are
checked before admission. A domain-separated digest of **those exact bytes**
is the ordinary format-70 invocation revision and definition. The store
submits one scalar task with no predecessors, no retry and `Hold` on loss.
Before launch, the adapter compares the native admission's invocation, fence
invocation and empty predecessor set to the bound plan; it sends the retained
bytes, not the offered bytes or a reconstruction from live source.

The private launcher selects `flow_sdk._local_config_worker` and an
independently chosen absolute Python path with a trusted SDK. The test stages
the checkout SDK into an offline venv built with `/usr/bin/python3.14`. The
launcher clears the environment and supplies only the two named values to
Python; Python itself may set its locale. Neither the offered frame nor
ambient environment selects the interpreter, module, keys or values. The
worker still independently validates the exact declarations before it reads
provisioning.

Clean scalar replies and clean `failed` replies use existing fenced ordinary
acceptance. The latter includes missing/invalid provisioning as observed by
the exact child before execution, with no retry or config-specific receipt.
Malformed, missing or uncertain exchanges follow ordinary loss/hold without a
completion or retry. An unconfirmed acceptance is not repeated.

SQLite retains the exact plan **commitment** and native receipt, not a
recoverable copy of the private config frame. The plan is retained separately
by the fixture owner. Passive receipt lookup does not use the frame, the
launcher, or any provisioning. Recovering the references from SQLite alone
would require a retained canonical typed-config plan record (or checked
content reference to it) keyed by the invocation definition/revision; no such
field or schema change is needed for this fresh-only, passive-reopen slice.
No resume, installed route or PostgreSQL behavior is enabled.

## Focused check

```sh
PYTHONPATH=python python3 -B -m unittest -v \
  tools.tests.test_local_config_reference tools.tests.test_local_plan_sdk

env RUSTFLOW_CONFIG_BATCH_SIZE=777 RUSTFLOW_SECRET_CONFIG_TOKEN=synthetic-ambient-é \
  RUSTFLOW_CONFIG_MODULE=poison RUSTFLOW_CONFIG_PYTHON=/bin/false \
  PYTHONPATH=/not-approved PYTHONHOME=/not-approved \
  cargo test --offline --locked -j1 -p flow-cli --bin flow-local \
    typed_config -- --ignored --test-threads=1
```

The SQLite check uses a random synthetic credential and a negative `i64`.
It verifies one epoch-one receipt for `False`, then removes the staged worker
and retained frame and reopens the unchanged result read-only. It checks
source/task/reference substitution, ambient and stock-route refusal, no body
entry on invalid provisioning, and a lost reply after real body entry that
leaves a hold. The child discards task logs; the test checks the frame,
accepted bundle and SQLite files for absence of the resolved values and their
digests. This scalar slice never opens CAS.
