> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Registered finite TIME-axis binding — LF-DX008 development

Use a `partition_time_axis` record to bind one axis of an exact registered sparse
space to exact TZif bytes and a finite half-open UTC horizon. This is an explicit
**TIME_INSTANTS** interpretation: axis values are canonical tagged integer UTC epoch
seconds within native i64 range. Other axes and sparse tuples retain their meaning.

Existing `partition_space` records remain label-only. Registering a time binding does
not change their ID or implicitly attach calendar semantics to ordinary invocations,
mapping previews, assets or completeness. A future workflow join must explicitly pin
the binding ID. Multiple bindings are possible; no current/latest binding is inferred.

## Native registration and query

First seal/register an ordinary sparse space through the public asset registry. For
example, members can retain two UTC instants for one ambiguous local clock reading:

```json
{
  "axes": ["hour", "tenant"],
  "members": [
    {"hour": {"tag": "int", "decimal": "400"}, "tenant": {"tag": "text", "value": "a"}},
    {"hour": {"tag": "int", "decimal": "4000"}, "tenant": {"tag": "text", "value": "a"}}
  ]
}
```

Members retain native canonical tuple order, not a Cartesian expansion. Obtain the
space's exact ID from its public response. Seal the following payload with
`record_type: partition_time_axis`, then register that sealed record using the existing
`rflow asset seal` and `rflow asset register` routes:

```json
{
  "space_revision_id": "partition_space:sha256:<exact registered ID>",
  "axis": "hour",
  "tzif_hex": "<canonical lowercase hex of the selected finite TZif file>",
  "start_utc": "-10000",
  "end_utc": "10000"
}
```

Use the actual file's proven horizon, not the illustrative numbers above. Sealing
validates portable shape; native registration independently proves the space/axis,
supported TZif calendar and every member's UTC value/horizon before admission. An
unsupported or unproven calendar can be structurally sealable but cannot be registered.

Query the exact returned binding ID with a file containing:

```json
{"axis_binding_id": "partition_time_axis:sha256:<exact ID>", "local_seconds": "4000"}
```

```sh
rflow asset time-axis query.json --workspace workspace \
  --profile profiles/candidates/prepared-python-linux.json --candidate-profile --json
```

`local_seconds` denotes a naive local-clock epoch-second count, as in the existing
pinned-calendar resolver. It is not a UTC timestamp, current time, timezone-name lookup
or instruction to fetch tzdb. The response retains binding/space IDs, axis, derived
calendar contract ID/source digest, horizon and read cut. Original TZif files and Python
are unnecessary after registration: exact source bytes are retained in the record.

## Calendar result versus membership

- GAP: no UTC candidate within a **proven** calendar region.
- UNIQUE: one candidate, even if no registered tuple matches it.
- AMBIGUOUS: two or more candidates, all retained under bounds. No earliest choice or
  assumed maximum of two is applied.

Each candidate has `utc_seconds` and `matching_member_indices`. Several tenants at
one UTC instant do not create calendar ambiguity. One registered side of a fold does
not make the calendar unique. Unregistered instants and unproven boundaries are not
painted as gaps; unproven local horizons refuse explicitly.

Derived calendar contract identity is not a separately registered calendar record or
IANA-origin authentication. The original time1 profile supports explicit-transition
horizons and refuses nonempty POSIX footers. Current time2 adds
[finite future rules](future-calendar-bindings-candidate.md); leap seconds,
unsupported versions and unspecified/unproven local time still refuse.
No daily-window/grain, predecessor scheduling, completeness, physical materialization,
snapshot guarantee, check PASS or publication is inferred. Responses say workflow
consumption NOT_INFERRED, checks NOT_RUN and publication NOT_PUBLISHED.

## Version and verification boundary

The original successor added catalogue6's `partition_time_axis` domain and required
`partition-time:1` under lf/2. No physical SQL, old D03 identities, existing sparse-space
payloads or pins change. Old workspaces require their matched readers; crossed readers
refuse before mutation. Original graph-boundary witnesses retain matched pre-time
readers rather than dropping unexpected required fields from their comparisons.
The later future-calendar transition changes only the TIME contract to version2;
keep the original time1 readers and evidence at their recorded cuts.

The development controls cover native refusals/correction, sparse multiaxis matches,
three-way ambiguity, missing membership, source-free query/inspection, exact revision
choice, corrupted proofs, a multi-KiB200-transition calendar, and complete-operation
exact/one-short/zero/fresh-scope/cut controls. Reply bounds remain independent. Earlier
[iteration feedback](../../qualification/progress/LF-DX008/time-axes-v1/feedback.json)
includes an overlarge reply-test setup that reached a work gate first; no limit was
raised, and its replacement reaches the actual reply gate with a valid long axis label.
[Fresh affected integration](../../qualification/progress/LF-T011/time-axes-development-v1/receipt.json)
and [independent acceptance](../../qualification/reviews/LF-DX008/time-axes-development-review.md)
cover this bounded durable binding/resolution increment. LF-DX008 remains in progress;
explicit invocation consumption is the next join, and actual task qualification stays
separate.
