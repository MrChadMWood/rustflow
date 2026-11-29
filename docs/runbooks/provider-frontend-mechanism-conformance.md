> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Explicit optional mechanism across frontends — RF-A11

The existing public graph factory can expose an explicit optional provider operation
to both Python and passive YAML. It constructs the same native terminal; it is not
an ordinary worker hiding provider work. No provider-specific YAML grammar, package,
catalogue, controller, handler registry or alternate execution route is needed.

The [retained factory](../../tests/fixtures/authoring/provider_graph_parity.py)
uses public `graph_asset` and `provider_operation`. Equivalent callers are:

```python
from flow_sdk import DAG
from bridge import observe

with DAG("mechanism") as workflow:
    observe()
```

```yaml
schema_version: 1
dag_id: mechanism
producers:
  observe:
    callable: bridge.observe
    assets:
      result: {namespace: demo, path: [provider-metrics]}
    scope:
      name: [local]
      account_scope: account-a
      resource_scope: objects.orders
```

Prepare each with the same explicitly retained `bridge` module using existing
`flow_sdk.prepare --entry ...` or `--yaml ...`, then run through the public native
prepared-project command with independently supplied operator resources, resource
grant and private credential grant. Only `observe/driver` executes: the `observe`
graph factory is construction-only. All three actual provider ports remain in the
contract even though the graph exports only `metrics`.

## Public inspection and implementation artifacts

```sh
flow inspect --workspace WORKSPACE --profile PROFILE --candidate-profile \
  --intent ORIGINAL_ID --json
```

Select the actual resource by `resource_ref` in
`data.command.arguments.driver_resources`. Its retained descriptor exposes
`implementation.executor_abi`, `artifact_path`, `artifact_digest`,
`artifact_size_bytes`, `entrypoint`, `executor_digest` and `implementation_id`.
Correlate its contract/implementation/resource with
`data.workflow.tasks["observe/driver"].provider_observation` and the producer attempt.
This public inspect works with prepared SOURCE/entry/bridge, credential values, service and
operator resource file unavailable. Exact run replay still requires matching
operator metadata and grant declarations, not live credentials or source code.

The conformance witness verifies public artifact/executor bytes, the actual native
bound Definition and Plan, and the complete task footprint. Selected provider
`dependency_contract.code_ids` remain the actual implementation fingerprint and
are compared unchanged. The full Definition (including its ID) agrees. Only request,
source-map and owner-expiry Plan references are excluded from semantic comparison.
SQL queries in the witness read verification structures; they are not presented as
public inspect fields or used to author requests.

HTTP503 fails normally; correction to200 under a fresh intent succeeds. Original
failure/success inspection and replay retain exact data after the prepared source, service
and credential disappear, with four authenticated physical requests total across
the two frontends and no replay requests. Ordinary following work proceeds after
terminal failure. Provider PASS remains a provider claim, not native check evidence
or publication; availability is UNVERIFIED, reference strength OPAQUE_PROVIDER_TOKEN,
native checks NOT_RUN and publication NOT_PUBLISHED.

## Names do not grant authority

An explicitly prepared ordinary module named `rustflow_builtin`, with a normal
`@task` named `http_version`, executes as ordinary Python and returns73. It receives
no provider resource/driver authorization and uses the ordinary executor, not the
provider executor. Native inspect/replay preserves that result without source.
This positive neighbor reaches execution; an early import refusal would not prove
the boundary. Only the explicit native implementation/descriptor and grants select
optional dispatch, never a reserved-looking module/function name.

This is RF-A11's original paired declaration/mechanism/artifact/name-authority
criterion, not a commitment to a broader provider catalogue or all future frontend
features. Ordinary prepared Python/established SDK calls remain the default route.
Whole LF-DX005/LF-T013, G2 and release obligations are distinct.

Reviewed evidence: [14-batch source-bound packet](../../qualification/progress/LF-T011/provider-frontend-mechanism-conformance-v1/receipt.json)
and [independent original-criterion review](../../qualification/reviews/LF-DX005/provider-frontend-mechanism-conformance-review.md).
Raw workflow.yaml remains; no claim that every preparation input was deleted is
needed. Six binaries are retained, five with traceable execution; trusted_builder
is an additional shared-setup build artifact. Later documentation records the
reviewed cut without extending full-task or release qualification.
