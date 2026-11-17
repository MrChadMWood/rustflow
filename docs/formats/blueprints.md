# Captured blueprints — implementation candidate

This is the LF-T012 candidate authoring contract. Native execution, composed
regressions, independent review and qualification remain required; this document
does not designate a supported release profile.

## Authoring and preparation

`flow_sdk.blueprint.Registry` accepts a finite list of local manifests. A manifest
declares `namespace`, `name`, `version`, `interface_version` (1), `documentation`,
`config_schema`, named `inputs`, named `outputs`, named `construction_inputs`,
`builder`, and `validators`. Unknown fields reject. Registrations are atomic;
duplicate coordinates reject even when their content agrees. Inspection returns
detached data, `builder: NOT_RUN`, and `NOT_RUN` for each custom validator, without
importing project modules.

Pass the registry JSON path as `blueprint_registry=` to `prepare` or
`prepare_yaml`. Preparation captures it as `rustflow-blueprints.json` alongside
explicit module bytes. There is no installed-entry-point discovery or implicit
download. Inside authorized prepared construction, `Registry.captured()` selects
that resource. Python and YAML use this same registry.

```python
from flow_sdk import DAG
from flow_sdk.blueprint import Registry

def build_definition(context):
    with DAG("example") as workflow:
        outputs = Registry.captured().instantiate(
            "local.four@v1", instance_id="component",
            config={"seed": 1}, inputs={}, construction_inputs={},
        )
    return workflow.definition(context)
```

The YAML equivalent is a `blueprints` mapping next to `producers`. Each instance
contains `component`, `config`, `inputs`, and `construction_inputs`. Tasks remain
ordinary native task instances under the component path; a component is not a
second scheduler or an opaque worker job.

Keep blueprint construction inside `build_definition(context)`: task loading
imports the captured entry, but does not invoke this construction function.
Calling `Registry.captured()` at entry-module scope during task loading refuses
with `BLUEPRINT_TRUST_REQUIRED`; task permission is not builder permission.

## Builder forms and validation

A Python builder declares an implementation descriptor with `module`, `callable`
and exact `source_digest`. It receives config, inputs and declared construction
inputs and returns a mapping of output names to graph output references. A
declarative builder contains ordered ordinary task or nested component
declarations and an exported output mapping. Bindings select one of `literal`,
`config`, `input`, or `[task, port]` in `output`.

The prepared worker executes custom validators only after native compile
authorization. A validator receives detached config and construction inputs and
must return a Boolean without mutating those arguments. Native portable-schema
validation is separate. Python results are trusted-code testimony, not an
independent native proof of arbitrary Python behavior.

The native Definition retains typed blueprint provenance and derives component
lock, construction observation and required-validator check references from it.
Construction commit and historical reads join this evidence to captured source
and environment. All expanded tasks are currently `OPAQUE_NONCACHEABLE`; no
cross-invocation expansion reuse is implemented.

Required failed, absent or unexecuted validation cannot authorize construction.
Admission and the worker permission transition recheck required evidence. The
existing `TRUSTED_COMPILE_OWNER_GENERATION_V1` policy expires at owner-generation
change; there is no separate mutable validator revocation registry. Historical
inspection does not itself authorize execution in a new generation.

## Bounds and compatibility

Configuration parsing uses the existing parser allowance. Schema validation
continues with `min(parser_remaining, schema_work)`, matching the existing
frontend phase model. Across configuration instances, conservative equal shares
bound the sum of these allowances; unused work is not renewed or transferred.
This covers the configuration-validation loop, not every surrounding capture,
normalization, historical reader, or SDK operation. Whole-path blueprint
work/depth coverage is still an outstanding implementation obligation.

Stores containing this meaning require `blueprint-provenance:1`. Older readers
must refuse unsupported semantic capabilities. Existing empty-reference
definitions do not acquire blueprint validation authority.

## Current evidence and remaining contract work

`ownlogs/management-20261111/blueprint-locks01/` retains development runs and failed
controls. `functional09.log` records 52 passing tests, including both forms from
both frontends, mixed assembly, four-task native execution, source-free cold
inspection, changed-code lock refusal and the failed-validator construction gate.
It also covers affected branch/handler/authoring-budget regressions.
Complete parity, nested diagnostic spans, strengthened declarative graph joins,
native stale/missing/forged evidence controls and independent review remain due.
LF-T012 and Q07/Q08/Q10 are not complete.
