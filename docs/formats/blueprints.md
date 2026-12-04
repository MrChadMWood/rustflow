# Captured blueprints — implementation candidate

This is the LF-T012 candidate authoring contract. Native execution, composed
regressions, independent review and qualification remain required; this document
does not designate a supported release profile.

## Authoring and preparation

`flow_sdk.blueprint.Registry` accepts a finite list of local manifests. A manifest
declares `namespace`, `name`, `version`, `interface_version` (1), `documentation`,
`config_schema`, named `inputs`, named `outputs`, named `construction_inputs`,
`builder`, `validators`, `input_contracts`, and `output_contracts`. Each named port
contract specifies `name`, `optional`, `codec` (`json` or `file`), `codec_version`
(`"1"`), `schema_id` (null), and `managed` (true), matching native task ports.
Unknown fields reject. Registrations are atomic;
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

Expansion prepares private graph containers and installs them only after complete
validation. Caller-held graph containers are not staging buffers. Existing input
references retain their graph/token identity; new component references become
ordinary references on installation. Inputs from another DAG reject even when
their task paths coincide. Exported producers must be members of the component,
including legitimate nested members; forwarding an outside input as an export
does not satisfy that contract.

Caller-held `DAG.keyed_map` declarations route to the active private expansion
when the receiver and references belong to its ancestor chain. Context entry/exit
cannot switch away from that expansion. Captured task-call locations install with
the validated graph; failed drafts discard their location associations without
refunding observation work. Generic static Definitions may describe NOT_RUN
requirements, but construction publication and validated construction-history reads
require consistency between blueprint proof and all lock/observation/validator
references, including when the proof is absent.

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
This covers the configuration-validation loop. Native-selected blueprint work
and depth also bound SDK expansion. Literal-input conversion and detached copies
share the invocation work allowance; copying is admitted before allocation.
Failed private preparation does not refund consumed work, including nested calls.
Private preparation admits one state-allocation unit, one per graph field, and one
per copied container plus entry before constructing a candidate. Nested copies pay
again from the same invocation balance. Installation separately admits its state,
reference and observer-map copying before allocation or public mutation. These
conservative graph-copy units supplement the literal traversal/copy units; exact
fit tests include both. They are not a byte/RSS or whole-process-memory claim.
Reference tracking also admits one unit before each retained handle entry,
including output/mapped/collection selectors and group members. Ancestor-reference
adaptation admits one unit before each shallow handle copy; temporary adaptation
collections admit their header and slots before allocation. The control-edge
cardinality check precedes adaptation. Task-call argument adaptation admits its
dictionary header/entries; input-subject validation uses the original reference
without copying. These costs use the same invocation balance and are not refunded
by caught failures. Strong tracking preserves valid escaped-handle rebinding.
Native proof-shape and path-depth validation are separate
bounded checks. These are scoped bounds, not a whole-process memory measurement.

Stores containing this meaning require `blueprint-provenance:1`. Older readers
must refuse unsupported semantic capabilities. Existing empty-reference
definitions do not acquire blueprint validation authority.
Readers accept legacy manifests without this additive capability for ordinary
history. New blueprint construction and interpretation still require the declared
capability. No legacy store is migrated or resealed. This successor does not
activate branch or keyed-generation capabilities.

## Inspection, diagnostics and invalidation

Use `flow inspect --workspace WORKSPACE --profile PROFILE --candidate-profile
--intent SOURCE_COMMAND_ID --json --blueprint-provenance` for retained manifests,
subjects, exported task ports and validator results. This works after project
source removal. The report explicitly says `execution_authorized: false` and
`authorization_scope: HISTORICAL_CONSTRUCTION_ONLY`.

Nested binding failures retain the original captured registry field pointer and
instantiation chain. YAML call-site spans require preparation with
`source_locations=True`. Native readers regenerate the diagnostic from captured
bytes; inspection does not import the project or rerun validators.

Generated producers share the enclosing DAG's task-path namespace. For example,
a Python blueprint instantiated as `shared` with a producer declared as
`publish` conflicts with a retained factory that declares `shared/publish`,
even if the two producers write different asset keys. Both composition orders
refuse before task dispatch or Definition publication. With captured call
locations for both, `flow compile` and `flow run` report the conflicting
resolved path and `ERROR` and `FIRST_DEFINITION` ranges with each module's label
and digest. Renaming the blueprint instance gives the producers distinct paths.

Distinct task paths do not permit duplicate logical asset keys. If an installed
blueprint expansion and a Python factory both produce the same `AssetKey`, the
combined Definition refuses with `DUPLICATE_ASSET_DECLARATION` before Definition
commit or task admission. When both captured call ranges are available, the
diagnostic reports `asset_key`, the later producer's `task_path` and the first
producer's `related_task_path`, with the corresponding `ERROR` and
`FIRST_DEFINITION` call ranges. These are producer calls, not decorator or
instantiation ranges. Passive inspection can recover the same report from
retained captures; missing call geometry does not produce guessed ranges.
Giving the producers distinct asset keys permits the composition without
changing their task paths.

Changed implementation bytes under unchanged coordinates refuse with
`BLUEPRINT_LOCK_MISMATCH`. Required validation failure refuses with
`BLUEPRINT_REQUIRED_VALIDATION_BLOCKED`; expired generation authorization refuses
with `STALE_BLUEPRINT_VALIDATION_AUTHORIZATION`. Prepare changed bytes and obtain
new explicit construction authorization and successful validation before use.
Old historical PASS remains historical evidence, not renewed execution authority.

### Generated predecessor declarations (private Python construction)

A Python blueprint can use `OutputRef.mapped(relation_id)` on a generated
consumer input. That call selects one content-addressed `partition_mapping`
revision for one DATA binding; it does not declare, merge, or replace a mapping.
Different inputs can select different revisions. Registering two relations over
the same endpoint spaces is not a conflict either: their exact IDs distinguish
them. Neither a duplicate task path nor a duplicate asset key tests a mapping
conflict.

Two top-level Python Blueprint builders can each contribute a complete
`PredecessorGroup` to the enclosing DAG. The key is the existing
`partition_predecessors` label, a case-sensitive ASCII identifier (already NFC),
not the contributor instance name or the relation ID. Use absolute DAG task
paths in the group. For example, each builder can declare the shared `balance`
group for a separately generated `state/seed` → `state/advance` DATA edge:

```python
from flow_sdk import PredecessorGroup
from flow_sdk.authoring import _contribute_partition_predecessor

# Inside each Python Blueprint builder; `axis` and `relation` are exact pins.
_contribute_partition_predecessor(
    "balance",
    PredecessorGroup(
        axis_binding_id=axis,
        mapping_relation_id=relation,
        grain="DAY",
        start_local_seconds="0",
        end_local_seconds="172800",
        state_tasks=("state/seed", "state/advance"),
        state_output_name="result",
        predecessor_input_name="previous",
    ),
)
```

The consumer independently selects `seed.mapped(relation)` for `previous`.
Successful expansions keep their contributions in the existing DAG transaction.
`DAG.definition` keeps disjoint labels and coalesces equal **complete** groups
(including canonical state-task order). Different declarations of the same
label refuse before a Definition candidate is returned, regardless of expansion
order. The Python exception carries the label and both declaration-call
ranges, in stable module/source order (one-based lines, zero-based UTF-8 byte
columns, exclusive end). These are CPython call positions, not task-call
positions, and are never serialized in the Definition. An enclosing DAG group
can coexist on a disjoint label or agree exactly; an incompatible root group
refuses without a two-range diagnostic because that declaration has no
contribution range.

The prepared-Python fixture executes the exact registered producer/consumer
edge with either contributor alone and with both equal contributors. Two
disjoint groups survive native Definition compilation. For conflicting
registered pins, `flow compile` and `flow run` refuse with one
`INVALID_AUTHORING_DEFINITION` diagnostic containing `predecessor_label`
and both original declaration-call locations in module/source order. Each
location names the captured module path, source ID, SHA-256, half-open byte
range and one-based line and Unicode-scalar column. No Definition, workflow
or runtime admission is committed. Passive inspection revalidates the same
report from the retained capture, without reopening project files.

The capture observer uses executed CPython call positions and captured AST
calls. Native validation requires two matching prepared Python members and
checks the precise byte and line geometry and the direct declaration with
the stated literal label in each original. This location check applies to
direct declaration statements, not aliases, computed labels, or forms whose
token boundaries cannot be established independently (such as a preceding
formatted string). With incomplete evidence there are no guessed locations.
Native validation authenticates source and range attribution, not a second
evaluation of the contributor's Python logic.
`GENERATED_PREDECESSOR_CONFLICT_V1` uses the existing optional prepared
Blueprint diagnostic in the major-1 authoring rejection; no Definition,
rejection frame, or store format version changes. The separate
`PREDECESSOR_INPUT_CONTRACT_MISMATCH` fixture remains a native cross-reference
control, not a merge test. This helper is private: no YAML contributions,
nested Blueprint composition, installed qualification or public activation is
claimed.

### Native external-effect composition

`flow_runtime::source::execute_with_effects` accepts explicit task-path / typed
effect-request pairs alongside the ordinary SOURCE command and private grants.
It compiles captured source, enrolls each task through the existing workflow
approval API, then runs the same native scheduler under the same owner generation.
The external-effect capability remains required and is not enabled by blueprint
support. Existing SOURCE entry points retain an empty enrollment set.

Current validator trust and immutable armed effect approval are independent.
The retained permission order is admission, channel binding, effect approval,
file-stage registration, worker registration, then blueprint validation before
permission mutation. Neither delegate replaces the other's subject proof.

Cold publication consumes the original validated construction and original
retained proposal at their historical cuts; it does not renew validator trust or
create an execution segment. Standalone invocation-deadline reads retain the
owning store root so historical blueprint verification still reads exact captured
bytes. No availability metadata substitutes for those bytes.

## Current evidence and remaining contract work

Independent review held the predecessor for legacy compatibility, input work,
export membership and transient graph mutation. Corrections and their successor
evidence live in `blueprint-locks01/corrections-result/`; re-review is required.
The predecessor evidence below retains its original scope and findings.

`ownlogs/management-20261111/blueprint-locks01/` retains development runs and failed
controls. `functional16.log` records 108 passing tests, including both frontends
and forms, mixed/nested assembly, exact native outputs 2/3/4/5, cold inspection,
diagnostic replay, lock/validator/port refusals, stale-generation admission and
permission-delegate controls, ordinary SOURCE and branch/handler/budget regressions.
`parity01.log` compares graph behavior across all four combinations while asserting
that exact capture locks, observations and validator identities remain distinct.
This is not whole semantic-identity equality or full frontend qualification.
Independent coordinator review and composed effects-permission integration remain
due. The broader frontend run retains one explicitly filtered inherited expectation;
see `frontends01.log` (failure) and `frontends02.log` (filtered successor).
LF-T012 and Q07/Q08/Q10 are not complete.
