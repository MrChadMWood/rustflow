> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Retained source bytes and source maps — internal candidate

The source boundary is implemented in `flow-model::source`,
`flow-store::source_capture` and the `source_capture` development example.
It accepts explicitly authorized, non-secret UTF-8 buffers. A capture-policy ID is
bound into identity but is **not** approved or interpreted by this implementation.
This is not a public capture-anything command, compiler, or execution permission.

## Bytes and durable order

`CapturedSource` owns the exact supplied bytes. It rejects invalid UTF-8 and
over-budget input before copying, preserving comments, spelling, normalization,
newlines and byte counts. Its source-snapshot ID uses the shipped schema and
canonical `source_snapshot` preimage; the retained blob uses raw SHA256.
This proves identity of the captured buffer, not atomic filesystem-version
exclusion under concurrent in-place writes. The fixture's bounded regular-file
reader never imports code and does not claim that stronger file-race qualification.

Under the existing OS-held metadata owner:

1. Commit `SOURCE_CAPTURE_INTENDED`, its immutable request/record binding and
   versioned metadata projection. The `source_capture_intents` row prevents a
   changed request from reusing the command after owner death, before completion.
2. Install bytes using the reserved `source.capture.pending` slot, sync the file,
   rename without replacement to `source-<raw-sha256>.utf8`, then sync the directory.
   Descriptor-relative opens reject symlinks, nonregular files, wrong ownership,
   unsafe permissions and hard links. Files are private mode 0600.
3. Only after installation may `PreparedSourceCapture::commit` append the source
   record, registration fact, intent receipt and projection in the metadata
   transaction. No metadata transaction spans source copying or filesystem sync.

Existing final objects are byte-checked and synced, never overwritten. A complete
matching staging file can finish installation; incomplete/different staging is
retained and blocks uncached installation. Cache reuse leaves unrelated staging
untouched. Interrupted pre-reference installation leaves a named immutable object
and durable intent, not an acknowledged source record. Retrying the original
request completes it without duplicate facts/payloads. A committed reference whose
bytes are missing, corrupt or symlinked rejects rather than silently repairing.
Incomplete staging maintenance and source-object GC remain separate future work.

`source_bytes` bounds individual captures and aggregate bytes read for a map;
source metadata also obeys query-row/byte limits. The capture budget must fit the
staging budget and conservative parser-memory headroom. These are bounded data
and allocation policies, not a claim of OS-enforced RSS or parser CPU limits.

## Maps and passive inspection

Source maps use the shipped `source_map`/`SourceSpan` shapes and canonical IDs.
The candidate requires unique source IDs, valid RFC 6901 pointer spelling,
canonical counters and positive 1-based line/column hints. Byte spans are
half-open `[start,end)` ranges inside the retained UTF-8 buffer and must land on
character boundaries. Registration reads the actual source bytes; it cannot
publish a map referring only to an uncommitted capture intent.

`Snapshot::inspect_source_map` validates registered records and creation receipts
at the captured cut, checks retained byte digests/lengths, and resolves pointers
against the registered definition payload. It reports retained-byte and pointer
checks separately from **unverified** compiler correspondence, capture-policy
authorization, line/column accuracy and expansion traces. It returns source
metadata, not raw source text or a permit. Removing the original input file does
not change this path; it reads the retained immutable bytes, never the old name.

Plan context inspection now includes this source-provenance report. Source-map
authority and capture policies remain explicitly unresolved despite successful
byte checks. Python task dispatch remains disabled pending the remaining joins
and admission rules; declared source-map annotations are not compiler truth.

Later LF-T011 compilation uses the additional
`source::validate_precise_map_bytes` boundary for newly emitted Python call maps.
It recomputes start line and Unicode-scalar column from retained bytes, without
changing the legacy passive hint contract above. See
[Python call provenance](python-call-provenance-candidate.md) for its exact
construction, fallback, interpreter and diagnostic-completeness scope.

## Evidence and compatibility

```sh
CARGO_HOME="$PWD/.cargo-home" cargo test -p flow-model --test source --locked --offline
.venv-dev/bin/python -B -m unittest discover -s tools/tests -p test_source_capture.py -v
```

Three model cases check exact owned bytes/NFC distinction, map geometry/pointers,
encoding and budgets. Ten actual store/process cases exercise original-file
mutation after capture, restart after intent/installation/commit, lost ACK,
changed-intent rejection, metadata-before-install rejection, corrupt/missing or
symlinked retained bytes, staging preservation, map inspection after original-file
deletion, and corrupt/missing capture-intent indexes. The initial red run observed
the missing `source_capture` example. No task/import marker is executed.

The new intent table changes the exact SQLite schema digest. Older candidate
workspaces reject; no migration, frozen-baseline modification or compatibility
approval is implied. The observed fault model is process death on this candidate
host, not sudden power loss, hostile same-user isolation, complete VFS race
qualification, source redaction/capture-policy approval or generic result-artifact
publication. Earlier receipts remain bound to their recorded sources.
