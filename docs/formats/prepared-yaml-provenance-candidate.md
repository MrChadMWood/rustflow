> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Prepared YAML task provenance — LF-T011 increment

Request precision with `python -m flow_sdk.prepare --yaml workflow.yaml
--source-locations ...` (or `prepare_yaml(..., source_locations=True)`). The default
keeps the old prepared entry bytes and coarse behavior. Explicit precision is not
silently dropped when its extra bytes exceed the unchanged selected source quota;
native compile refuses normally. The already-existing prepared-source candidate
profiles may be selected explicitly; this increment changes no profile limits.

The runnable `--asset-workflow` grammar declares tasks under `producers`. Native
validation returns a separate `task_origins` object with `coverage: TASK_KEY_ANCHOR`
and `paths`, keyed by stable decoded task path. Each value has decimal-string
`byte_start`, `byte_end`, `line`, and `column`. This is not part of the semantic
manifest. The existing strict Saphyr parser supplies the actual lexical key range,
including quotes; it does not supply a fabricated complete collection end. The
anchors locate multiline task declarations too. Passive `steps` is not this runnable
grammar and receives no new promise.

Before this increment, `prepare_yaml` retained original UTF-8 YAML as a Python
literal in the generated entry, not as a known source resource. Opted-in preparation
keeps that compatible entry data and additionally retains the same bytes under
the exact reserved resource path `rustflow-source/workflow.yaml`. A dependency
collision refuses. No other `.yaml` resource is implicitly treated as author code.
The ordinary resources/ZIP format is unchanged; there is no new prepared version,
record domain, table, scheduler, or writer. Old readers retain their old meanings;
old prepared YAML without origins continues with whole-root fallback.

The builder translates path-associated anchors to `/tasks/N` in canonical task-path
order, using the existing SourceMap channel. It does not parse YAML, execute task
bodies, or attach location fields to Definition tasks. Native capture independently
derives the `yaml` SourceSnapshot from the retained manifest's digest-checked known
resource, never a worker-supplied snapshot. The existing sealed archive transport
and worker member verification are retained. This is the same trusted construction
testimony boundary as Python maps, not cryptographic author-semantic proof.

The existing model/core/store boundaries check source-set membership, geometry,
UTF-8 boundaries, actual CR/LF/CRLF line and Unicode-scalar column, and normalized
semantic pointers before publishing the Definition/map. Root encoded bytes plus
distinct selected raw Python/YAML snapshots share the original source-byte cap.
The YAML source consumes one of the existing 128 known-source slots. Parser/schema
work and origin metadata spend existing frontend allowances; candidate response,
archive, source, process, and inspection query limits are not raised. Duplicating
YAML as entry data and a resource can therefore refuse at the original quota.

`inspect --source-locations` reads only retained native bytes. `sources[].module_paths`
is a compatibility-named captured-source label list: YAML uses the reserved relative
label above, never an invented original filename or wrapper-relative offsets.
Snapshot language distinguishes otherwise identical Python/YAML bytes. A prepared
root with no actual wrapper call keeps `source_utf8: null` while its bytes stay
retained. The report keeps `semantic_mapping_verified: false` honestly.

Runnable YAML `YAML_UNKNOWN_FIELD` diagnostics identify the offending key's JSON
pointer and original lexical key range, including quoted keys, at root or nested
closed mappings. Byte offsets refer to original UTF-8, with original line/column
geometry; they are not ranges of the value or whole mapping. The existing bounded
diagnostic response can be omitted when it does not fit, without changing the
refusal code. This passive rejection grants no execution or apply authority and
does not require opted-in prepared-source retention.

This delivers successful task-declaration location anchors and ordinary native
execution/source-free inspection. It does not close full-node spans, all YAML error
locations/semantics, branch/planning parity, Q07, full LF-T011, aggregate M64, or release
qualification. The existing Python/YAML normalized-context parity oracle still
retains real environment/code identities; provenance does not erase closure changes.
