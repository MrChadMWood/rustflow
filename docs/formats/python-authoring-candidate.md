> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Ordinary Python authoring construction — LF-T008 candidate

The thin `flow_sdk` package now provides `@task`, `DAG` context-manager and `@dag`
construction forms. Decorated calls bind arguments/defaults and return named
output references; they never invoke task bodies. Right-shift adds an explicit
control edge. One DAG object (aliases deduplicated) is selected from a captured
module without requiring a custom `build_definition` or output manifest.
The existing explicit trusted-builder callback remains a separate construction
form and converges on the same native-validated record.

Task paths use explicit IDs or deterministic function-name occurrences; duplicate
full paths reject rather than being silently renamed. Candidate identifiers are
the current native builder's ASCII subset. Callables are top-level module Python
functions; closures/lambdas, generators/coroutines and unsupported signatures
reject explicitly. `implementation.qualname` resolves the decorator's preserved
`__wrapped__` function. This is an importable attribute path, never a pickle.

Literal inputs encode the existing bounded Value model (null/bool/int/f64/text/
bytes/list/map). Strings resembling references remain literal. Actual OutputRef
arguments produce explicit output bindings and DATA edges. Default outputs are
required managed json/version 1 declarations; unknown codec labels have no object
serialization/pickle fallback. This construction increment did not implement
built-in file output execution or typed runtime context; the later
[managed-file candidate](decorated-file-output-candidate.md) describes a bounded
selected-task route.

For a live task reference, `ref.output_names` returns an immutable tuple of names
selectable with `ref[name]`. For example, a task declared with
`outputs={"rows": Output(), "count": Output()}` can wire `consume(ref["rows"])`;
`ref.output_names` lists `("count", "rows")` in sorted order. A
`graph_multi_asset` reference lists its export names in the order returned by
the graph factory. A single `graph_asset` returns its terminal output reference:
its `output_names` lists the terminal task's selectable ports, which may include
ports other than the asset's selected output. A collection reference lists only
its selected port. A port named `output_names`
remains selectable with `ref["output_names"]`. Reading the
property does not add tasks or edges; stale references are rejected. These are
declared ports, not evidence that an output exists or was accepted at runtime.

Python records proposals only. Rust rechecks the compiled schema, native-bound
implementation/environment/policy/resources, finite graph caps, endpoints/ports,
exact DATA-edge/binding correspondence, duplicates and acyclicity. Tasks and edges
are sorted natively before identity sealing. Storage also revalidates graph links
on construction commit/read. This validation is pure and does not schedule work.
All default task dependencies/effects remain OPAQUE_NONCACHEABLE/OPAQUE.

The isolated native builder sends immutable SDK bytes/digest in one to four bounded
AUTHORING_SDK fragments followed by BUILD, after durable native permission and
source-bound compile authorization. Each fragment is at most 4,096 UTF-8 bytes
with a zero-based integer index and common integer count (at most four),
binding/source/environment/full digest. Subject/order/count/size mismatches reject;
the same aggregate byte budget includes every header. Fragments must match BUILD's
binding/source/environment, and the assembled SDK must match the full digest. The SDK is loaded only
after the complete matching grant as a builtin module inside that fresh
process, not installed or located through project sys.path. Bootstrap and SDK
digests both enter the environment manifest and native compile binding. No frame
or profile limit was increased: an initial argv-bundled approach hit RESOURCE_LIMIT
and was replaced with this explicit bounded grant path. SDK/project frames are
separate so the existing 12,000-byte partial-frame oracles remain executable.
The typed-context increment exposed another SDK growth regression and introduced
these bounded fragments without raising any limits; historical two-frame receipts
remain bound to their earlier sources.

AUTHORING_REJECTED is a closed private I03 response carrying major/kind/binding/
source_id/environment_id/code. Native dispatch accepts only known diagnostics
and matching subjects; rejection grants no definition/execution authority.
The SDK is ergonomic declaration code, not a second scheduler or writer. Trusted
project top-level code still requires explicit authorization and is not sandboxed.

Real tests compile an ordinary two-task fixture, persist the normalized graph,
observe no bodies/admissions/Results and inspect natively after source removal
with no Python PATH. Additional controls cover decorated DAG literals, unsupported
closures/codecs, duplicate IDs, native cycles, unknown tasks/ports, duplicate edges
and missing DATA edges. These construction-only results do not complete LF-T008 or
qualify the whole Q07/Q10/Q12 cases. Later increments added finite workflow
execution, decoded DATA dependencies, scalar and managed-file results, and typed
context within their candidate scopes; see the
[historical slice exit](../runbooks/python-workflow-slice-exit.md) for its limits.

The historical [decorated worker increment](decorated-worker-candidate.md) executed
a selected None-returning root under the output-less pilot; that increment alone
did not run the dependent DAG or materialize scalar/file Results. For the current
prepared Linux candidate route, the [two-task quickstart](../runbooks/local-candidate-quickstart.md)
shows a dependent scalar workflow and its trust and profile restrictions. It is
not a general file, platform, or release qualification.
## Optional scalar increment (LF-T011)

`@task(optional=True)` supports explicit `ABSENT` for the single builtin json/v1
result port. Present `None` remains JSON null, required absence is refused, and
missing completion declarations are not inferred as optional absence. The native
parent commits an absence slot only after quiescence and blocks DATA consumers
without invoking them. See [optional scalar output](optional-scalar-output-candidate.md)
for exact wire/store/frontier semantics and remaining named/multiple/file scope.
# Successor transport

RF-DATAOPS-001 / LF-DX003 replaces the historical fragment transport described
below with [SDK bundle v1](sdk-bundle-v1.md). Existing receipts retain their
original source scope; current candidate qualification uses the bundle protocol.

## Bounded local task resources

`task(..., resources={...})` accepts explicit positive integer `cpu_units`,
`memory_bytes` and `log_bytes` requests. The SDK snapshots the mapping and rejects
invalid declarations transactionally. Native normalization rechecks the selected
profile; workers remain one per task, and staging/external/policy/environment
fields retain their native bindings. The optional `provider_operation` and
`http_version` helpers accept the same resource mapping.

For example, under an operator-selected profile with at least two worker slots,
two CPU units, 67,108,864 memory bytes and 65,536 log bytes, these independent
ordinary tasks can overlap:

```python
from flow_sdk import DAG, task

@task(resources={"cpu_units": 1, "memory_bytes": 33554432, "log_bytes": 32768})
def compute(value):
    return value + 1

with DAG("independent") as workflow:
    compute(1)
    compute(2)
```

Capacity-one profiles remain serial. Default full-profile memory/log requests can
also serialize work despite spare worker slots. The native scheduler admits only
ready tasks whose aggregate durable reservations fit; author declarations are
requests, not authorization. See [runtime admission](runtime-admission.md) for
cleanup, compatibility and development-evidence limits. This local increment is
not parallel-performance/profile qualification or full Python/YAML asset parity.
