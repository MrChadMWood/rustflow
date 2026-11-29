> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Typed binding and phase candidate — LF-T009

`flow-model::binding` parses the existing five closed D03 shapes from
`records.schema.json`: literal(Value), output(task_path, output_name),
context(field), parameter(name), and secret(reference_id, capability_scope).
Unknown fields/kinds, empty references and noncanonical identifiers reject.
Literal Value strings/maps are never reinterpreted as another binding kind.
This shared model is now used by Definition validation and native task input
materialization, rather than keeping separate ad-hoc literal/output parsers.
The existing Definition.parameters field retains its published general Value shape
for passive records. A tagged-map/name requirement applies only when actual
parameter references are present; null is never converted into an empty map.

## Passive phase inspection

`flow bindings FILE --profile PROFILE --candidate-profile --json` is offline
inspection, using `schemas/binding-request.schema.json`. An example is
`tests/fixtures/config/binding-phases.json`. It owns no process/store/secret
resolver, and every report sets `execution_authorized: false`.

| Binding | STATIC | PLAN | RUNTIME inspection |
|---|---|---|---|
| literal | Exact Value READY | Same | Same |
| parameter | DEFERRED | Supplied bound parameter READY or ABSENT | Same |
| context | DEFERRED | DEFERRED | Explicit observation READY or ABSENT |
| output | DEFERRED | DEFERRED | Still deferred to COMMITTED_OUTPUT_JOIN authority |
| secret | DEFERRED | DEFERRED | Still deferred to AUTHORIZED_WORKER authority |

STATIC rejects supplied parameter values; pre-runtime phases reject context
observations. Runtime context is explicit PRESENT(Value) or ABSENT, not a null
alias or a value derived from the clock. The candidate supports run/attempt/
segment/task identity, optional mapped/partition key, logical interval, invocation
kind and configuration. MANUAL/SCHEDULED are inspected supplied kinds, not a claim
that calendar scheduling has been implemented. Interval shape is start/end text;
calendar/timezone semantics remain separately qualified. Unknown context fields
or incompatible typed shapes reject. Declaration syntax may retain other normalized
context symbols, but unsupported inspection/runtime fields are not materialized.

Supplying an output-value map or secret plaintext/value field is invalid. Reports
retain reference/scope metadata only and never fetch/hash secret bytes. A matching
reference name does not erase a different capability scope; no supplied scope is
represented as an observed destination/account proof. Ordinary supplied parameter/
configuration Values are nonsecret caller data, not a secret-resolution channel.

All observations are caller-supplied/nonexecuting; READY means this pure projection
has a Value, not execution permission or producer availability. Bounds cover tagged
values, aggregate phase visits, serialized rows and complete request/output. Missing
values have no `value` member. Output joins remain in the fenced store's existing
producer/availability/Result verification path, and secrets remain deferred even
when a caller names the phase RUNTIME.

## Actual parameter worker integration

Ordinary sources can declare parameters without a custom builder manifest:

```python
from flow_sdk import DAG, task, parameter

@task
def consume(value):
    return value + 1

with DAG("parameters", parameters={"threshold": 7}) as workflow:
    consume(parameter("threshold"))
```

The SDK records a parameter binding; it does not call the task or resolve runtime
decisions. Rust validates Definition parameters/bindings, materializes the exact
retained Definition parameter before admission, captures the Value in input/plan
context, and reconstructs it again before the worker's typed permission. Missing
parameters refuse before task admission/body. Present null reaches the worker as
None, and a literal `${threshold}` remains text. Changing supplied source parameters
changes retained source/Definition identity and worker input. This adds no cache
reuse, invocation override, secret delivery or context-reference worker authority.

`tools/tests/test_binding_cli.py` and `test_parameter_worker.py` run real native
inspection and fresh prepared processes. The [fenced runtime context increment](fenced-runtime-context-candidate.md)
adds manual native context references and explicit optional absence. Broader scheduled/partitioned context,
authorized secret injection/scrubbing, effective configuration integration, schema default/
constraint lowering and complete LF-T009 acceptance remain ahead. The candidate
updates SDK/build identity and keeps the existing fixed IPC/profile/product bounds.
Prior qualified LF-T008 source/binaries remain retained; these edits are not its
retroactive requalification.
