> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Finite native multi-input validation candidate

```sh
target/debug/rflow validate-schema FIRST --input SECOND --profile profiles/candidates/builder-linux.json --candidate-profile --json
target/debug/rflow validate-yaml FIRST --input SECOND --profile profiles/candidates/builder-linux.json --candidate-profile --json
```

Each file is one independent UTF-8 YAML document. Multiple files do not merge DAGs,
resolve cross-file references or authorize execution. One invocation uses one fresh
native helper, one hard CPU/address-space envelope, one deadline and one atomic
response. Single-file report shape remains unchanged. Required validators remain
NOT_RUN and apply/execution remain false. This is not workflow batching or a new
durable source/archive format.

## Profile origins and admission

No new numeric defaults or enlarged profile/IPC limits are introduced:

| Existing field | Invocation admission |
|---|---|
| query_rows, graph_nodes | Input/result count bounded by their minimum before opening inputs |
| source_bytes | Entire encoded multi-input source envelope, including count/item headers |
| source_tokens | Cumulative semantic event allowance, no per-file refill |
| graph_nodes | Cumulative prospective owned tree nodes checked before construction |
| inline_value_bytes | Shared decoded scalar bytes; includes keys as in the single-document event gate |
| parser_work | Shared parser/conversion/topology/semantic work plus conservative digest/output/model-revalidation byte charges |
| schema_work | Separate cumulative structural/schema assertion allowance, also charged to remaining parser work |
| metadata_document_bytes | Shared conservative logical retention, no refund when earlier trees drop |
| query_bytes, ipc_frame_bytes, ipc_total_bytes | One bounded atomic response/transport, existing framing deductions |

The parent checks count before opening files, accounts framing/source lengths and
uses only remaining input capacity for metadata preflight/bounded capture. Actual
captured bytes, not nominal metadata, are framed. Parent memory is source/frame
bounded, not a filesystem snapshot. The helper admits its outer body before reserve
and then checks count/headers/item spans and shared budgets before typed-tree work.
The bounded raw source envelope is scratch; it does not claim every scanner or
allocator operation is precharged as an accepted model allocation.

Private same-image transport is u32be count plus u32be length/body pairs inside the
existing outer frame. It must consume exactly that frame; zero/oversized counts,
empty frames, truncation and trailing bytes refuse. No compression, EOF-delimited
multi-document YAML, new listener or alternate scheduler is added. CPU/AS caps are
installed before the outer frame is read and never renewed per item.

## Results and failures

Success has `NATIVE_MULTI_INPUT_VALIDATION_CANDIDATE_1`, ordered `results` with
input_index, raw-source SHA256 and the ordinary per-input passive report. The parent
rechecks count/index/digests against its captured sources after helper exit/EOF.
`input_manifest_sha256` identifies the exact private transport bytes, not a retained
SourceSnapshot, Definition or public-format identity. Original byte ranges inside
each report are relative to that input. Paths are not duplicated into success
reports; caller order and hashes bind them.

Admission counters expose input/event/node/decoded-byte use and remaining schema /
logical retention. `parser_work_before_footer` is explicitly measured before the
final footer; footer emission still must fit remaining work/response capacity.
Counts/logical record costs are not measured heap/RSS or a performance qualification.

No response escapes until all items and final framing/footer checks succeed. A late
failure keeps machine data:null and the original code. Available diagnostics carry
the correct input_index, original file label/digest and per-input byte origins.
Unlocatable transport failures have no fabricated item/source; diagnostic-budget
loss stays explicit. Previously valid private reports are discarded, not emitted.

The existing remaining-wire cleanup, actual kill/reap/EOF and no-attempt access
policy apply to the one helper. Real held-open private controls reject 0xffffffff
outer length/count without waiting for omitted body/item data. Public controls
exercise independently legal inputs exceeding cumulative budgets, exact/over source
and logical retention, late validation failure, one-helper access observation and
unexecuted validators. Full model/NFC/parity/expansion, before-allocation gaps for
unqualified scratch, platform/support, clean task exit and whole Q08/Q09/release
still require their exact evidence.
