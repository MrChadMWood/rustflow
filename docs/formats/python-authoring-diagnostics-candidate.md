> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Duplicate Python task-path diagnostics — LF-T011 candidate

Public `rflow compile SOURCE` and `rflow run SOURCE` now report a duplicate resolved
task path with two original-byte expression ranges: `ERROR` for the rejected call
and `FIRST_DEFINITION` for the first admitted construction call. The established
`INVALID_AUTHORING_DEFINITION` code, INVALID category, exit 2, data:null and one
terminal machine envelope remain unchanged. Human mode writes the same bounded
diagnostic object on stderr. No task body is executed and no Definition or task
runtime admission is committed for rejected construction.

## Producer and native boundary

The captured-call observer uses the graph and resolved path supplied by the
SDK's duplicate-task-path rejection, not traceback locals or function names.
It looks up the previously observed successful call, including calls installed
by blueprint expansion. Metadata is associated with the specific exception
object: catching one duplicate cannot attach its origins to a later unrelated
error. Missing instruction ranges or a dynamic first call do not produce
guessed related locations. A loop can truthfully have identical source ranges
for both construction occurrences.

For two distinct task paths that produce the same asset key, the SDK reports
`DUPLICATE_ASSET_DECLARATION` while assembling the Definition. When both
construction calls were observed, the same range machinery attributes the
later and first producers and supplies `asset_key`, `task_path` and
`related_task_path`. Native checks the proposed key and distinct paths and
verifies the ranges against the retained bytes; it does not independently
re-evaluate the factory to establish semantic attribution.

The private AUTHORING_REJECTED frame carries an optional diagnostic and explicit
boolean omission flag. The same source/environment/launch binding checks remain
mandatory. Native `flow-core::authoring_diagnostic` validates the finite reason,
ASCII path segments, exact field sets, two spans, source identity, original byte
boundaries and recomputed line/scalar-column coordinates. Unobserved expansion
sites reject. A forged first-call line sent through actual native IPC is rejected
as SOURCE_LOCATION_MISMATCH, not rendered as a verified location.

The parent retains diagnostics only if its existing abort cleanup observes
quiescence. Unresolved shutdown replaces the diagnostic with SHUTDOWN_UNRESOLVED.
Diagnostics are not a successful process receipt or construction permit. Existing
failed source-command/construction recovery barriers remain pending; this increment
does not add durable failure replay or permission to rerun an unfinished import.

## Public shape and bounds

Working command-result schema spans remain distinct from retained SourceSpan
records. Details bind native-selected display source_path, captured original
source_sha256 and source_id, plus resolved task_path. Spans are half-open byte
ranges with 1-based Unicode-scalar columns, preserving CR/LF/CRLF source bytes.
The public candidate schema now includes the already delivered compile/run
operation names and optional source_id/task_path detail fields.

Private diagnostic emission spends the unchanged frame/total allowance. If its
optional payload cannot fit, the producer retries only the essential rejection
with diagnostic_omitted:true; failed socket writes are not retried as quota loss.
Native display binding counts the complete would-be machine error envelope
against query_bytes. Optional details/ranges are omitted if it cannot fit, with
DIAGNOSTIC_RESOURCE_LIMIT and the original essential code preserved. The minimal
essential error follows the existing diagnostic-envelope refinement even when a
profile cannot fit optional context. No source, SDK, graph or IPC limit increases.

## Evidence and remaining work

Nine public controls cover compile/run, Unicode/CRLF, multiline and group/root
collisions, same-call loops, stale exceptions, dynamic-origin absence, human mode,
working-schema validation and actual forged-origin rejection. Two native controls
exercise malformed/foreign/unobserved origins and explicit quota omission; they
are not relabeled as process-fault tests. The initial missing-public-span failure
is retained under qualification/progress/LF-T011/duplicate-diagnostic-reproduction/.

Successful source maps and these authoring errors do not complete native cycle/
type offending-path diagnostics, duplicate group origins, branch/output/wiring/
callable semantics, whole Q07/parity, durable failure recovery, task exit or release.
