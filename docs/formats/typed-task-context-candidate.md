> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Restricted typed TaskContext candidate

LF-T008 decorated tasks may request injected context with a required,
keyword-only parameter named `context`, annotated `TaskContext`:

```python
from flow_sdk import DAG, TaskContext, task

@task
def produce(*, context: TaskContext):
    assert context.task_path == "produce"
    return 7

@task
def consume(value, *, context: TaskContext):
    return value + 1

with DAG("local") as workflow:
    consume(produce())
```

Construction omits this parameter from user bindings without calling the body.
Explicit `context=` overrides, positional/defaulted/untyped reserved context
parameters reject. Exact string annotations `TaskContext` and
`flow_sdk.TaskContext` are accepted for postponed annotations; arbitrary annotation
expressions are never evaluated. Other ordinary parameters retain exact argument
binding/default behavior. These checks use `UNSUPPORTED_PYTHON_CALLABLE` or
`INVALID_AUTHORING_DEFINITION`; native admission separately rejects forged
`context` input bindings with `UNSUPPORTED_TASK_BINDING`.

After matching EXECUTE_PERMISSION, the isolated worker constructs the builtin SDK
type from the native channel binding and decoded configuration. Fields are
`run_id`, `attempt_id`, `segment_id`, `task_path`, `incarnation`, and
`configuration`. Configuration mappings are recursively read-only mapping proxies;
lists are immutable tuples; scalar Values preserve null, bool, bytes and other
builtin types. Field assignment/deletion is rejected. Native input preparation
also rechecks configuration against the retained immutable Definition before
grant, alongside DATA proof reconstruction.

The object carries no channel handle, workspace/store, scheduler, publisher or
secret resolver. File-declared tasks additionally receive the native-bound staging
helper described in [decorated-file-output-candidate.md](decorated-file-output-candidate.md);
it proposes output and cannot grant Result/installation authority. Read-only behavior is an API boundary,
not hostile-code sandboxing: trusted Python can bypass ordinary object mechanics.
Current opaque/noncacheable task contracts remain unchanged; context access does
not assert deterministic reuse. Legacy undecorated callables retain their older
dictionary context until their separate contract is revised.

The SDK and bootstrap byte changes invalidate prior executable/environment
bindings for new execution. Historical component receipts remain source-bound;
no baseline or old evidence is resealed, and passive receipts need no SDK import.
Existing IPC/frame/deadline/profile limits are unchanged.
Builder SDK delivery uses at most four 4,096-byte subject/digest-bound fragments
so the larger SDK fits the existing stricter partial-frame controls. Real
bootstrap peers reject malformed subjects/order/counts/sizes before BUILD and
verify that correct fragments alone cannot load SDK/project code.

## Evidence and remaining work

`tools/tests/test_python_context.py` exercises actual native construction and fresh
workers: post-permission injection/native attempt identity, typed/deeply read-only
configuration, no-source/interpreter passive receipt, signature/override/forged
native input rejection, safe string annotations, pregrant owner loss and two-task
shared-Run/distinct-attempt context. Reproduce with prepared Python:

```sh
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_python_context.py -v
```

Builtin managed file stages and result declarations now have a selected-task
component; managed file inputs/shared-run execution remain ahead. No path or digest
supplied by this context grants output authority. Logging/secrets/effects/continuations, public source-to-run client,
complete environment closure, full Q07/Q10/Q12 and release qualification remain
open. LF-T008 is not DONE.
# Successor transport

RF-DATAOPS-001 / LF-DX003 replaces the historical fragment transport below with
[SDK bundle v1](sdk-bundle-v1.md), preserving typed context/permission meaning.
Current stored context binds `sdk_bundle_digest`; prior receipts/readers retain
their own schema/source scope.
