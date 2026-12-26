> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Pinned static-coordinate invocation — in-flight candidate

One manually selected coordinate runs the ordinary finite native workflow.
Python and prepared YAML use the same invocation, scheduler and fenced writer.
This candidate is not full partition/time/calendar/mapping or G2 qualification.

First seal and register a native `partition_space` through the existing asset
commands. For example, the payload below contains two explicit members, not an
implicit Cartesian product:

```json
{
  "record_type": "partition_space",
  "payload": {
    "axes": ["tenant"],
    "members": [
      {"tenant": {"tag": "text", "value": "a"}},
      {"tenant": {"tag": "text", "value": "b"}}
    ]
  }
}
```

Use `rflow asset seal ...` then `rflow asset register ...` with the selected profile
and workspace. Pass the returned immutable revision ID and a member index to
normal source execution:

```sh
rflow run workflow.py --partition-space partition_space:sha256:... \
  --partition-index 0 --workspace ... --profile ... --interpreter ... \
  --trust-project --intent command:r128:... --json
```

Prepared projects additionally use `--prepared-project`; candidate profiles require
the normal explicit `--candidate-profile` selection. The index refers to the
exact registered record's canonical member order. It cannot be rebound to newer
membership. Wrong or missing members refuse before project import/admission.

`context_ref("partition_key")` or the corresponding `TaskContext.field` returns
the native context value with `space_revision_id` and a `values` mapping. Null
axis values remain explicit values; missing axes are not inferred as null.
The entire workflow uses one selected coordinate in this scope. Dependencies
must carry the same optional selection; cross-coordinate mappings are not
implicitly introduced by passing a result ID.

Native Source/Workflow/Task requests, Plan units, Attempt and execution permission
retain the original selection. A source child cannot substitute another member,
revision, construction or absence. The worker accepts a present partition context
only when it equals the native permission value. Authoring/resource/secret policy
remains independently enforced.

The usual declared-asset capture resolves the coordinate from the actual admitted
attempt and derives the partitioned AssetDefinition/Binding/Materialization.
It refuses wrong coordinates, dropped partition metadata and labels applied to
unpartitioned executions. Publication still requires independent exact-version
native checks and explicit acceptance. Capture and passive replay use retained
evidence after source removal; new membership does not rewrite old executions.

Required `partition-invocation:1` is an explicit lf/2 semantic successor with
unchanged SQL. Matched predecessor readers remain required; there is no migration
or resealing. Current tests are focused development evidence. Aggregate direct
admission, direct parent/source guards and wrong-coordinate controls exist;
the private genuine-permit inherited-budget negative also passes with unchanged
profile identity and native records. Complete affected integration and final
review remain pending. Typed time/dynamic axes, calendars,
mapping composition and inverse repair impact retain LF-DX008 and joined gates.
