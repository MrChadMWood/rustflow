# Candidate command results and offline logical history

LF-T004 / D06 / D16. Public freeze remains LF-T013; real run retention and
store-backed read cuts require later runtime/store slices.

Every implemented command accepts `--json`, producing exactly one terminal
`schemas/command-result.schema.json` envelope on stdout. It has an operation
status and independent `execution`, `required_outputs`, `checks`, `publication`
and `shutdown` dimensions. A successful history read returns operation `OK`
and exit 0 even when the stored execution is `FAILED` or shutdown unresolved.
Non-run operations use `NOT_APPLICABLE` domain dimensions. Errors contain only
stable bounded safe codes; arbitrary paths, arguments and raw exception text
are not reflected. Error source locations/incident storage are not yet exposed.

The internal Unix candidate creates a 128-bit command ID from `/dev/urandom`.
Entropy failure returns an I/O error with null command ID, without running the
operation. This does not qualify another platform's entropy adapter. Read
operations write no command receipt or managed workspace metadata. Mutating
`init` uses the explicit stable `--intent` as its command ID, rather than creating
a different transport ID on each retry; see [storage](../runbooks/storage.md).

Pre-dispatch invalid input/unsupported capability exits 2/3. Runtime issue
precedence is 6 (uncertain/unresolved stop), 10 (I/O), 8 (capacity), 9 (confirmed
cancellation), 7 (conflict), 4 (blocked/wait), 5 (definitive failure). Actual
workflow outcome reduction remains LF-T018. Inspect does not reinterpret domain
failure as failure of the read operation.

## Code-free logical history smoke

```sh
target/debug/flow capabilities --json
target/debug/flow history tests/fixtures/history/failed.lfr --profile profiles/candidates/native-read.json --candidate-profile --limit 2 --json
```

The fixture is explicitly synthetic; it is not a retained real workflow or
physical quiescence receipt. Its file has the five-byte `lf/1\n` header, followed
by JSON with exactly `schema_version`, `run_id`, `outcomes`, `events`. Run identity
uses `run:r128:<32 lower hex>`. Every event has exactly `sequence` (canonical u64
decimal string), `kind`, `entity_id`, and `message` (passive strings). Sequences
are positive, strictly increasing and never silently sorted/deduplicated.

`--limit` is required and capped by profile `query_rows`; encoded page data is
capped by `query_bytes`. The complete fixture is bounded by metadata document,
depth and work caps before a page is returned. This early logical-file reader
does scan its bounded file on each request; it makes no history-independent
query-cost claim. Indexed/as-of store queries are separate later work.

Each page returns its raw JSON-body SHA-256 cut, events, `has_more` and a nullable
`next_cursor` containing `cut`, `after`, and query identity `history/1`. Continue
with `--after SEQUENCE --cut DIGEST`. A continuation without a cut rejects;
changed bytes or a cursor from another source return `STALE_CURSOR`/exit 7.
There is no OFFSET query, mutable current-head substitution, source write,
Python import or execution callback. A digest binds bytes, not authenticity.

Future headers reject before body interpretation and leave the source unchanged.
The native process smoke runs with Python absent from PATH in a fresh directory.
The command schema is validated by the independently prepared Python jsonschema
development package; none of that dependency is used by the native inspector.
