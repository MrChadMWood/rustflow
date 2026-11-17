# LF-T055 local completed-file contract gap

**Historical checkpoint, superseded 17 November 2026:** the coordinator selected
the additive development wire after independent assessment. See
`docs/formats/local-observation-files-development-v1.md`. The engineering wire
choice is resolved; the omissions below describe commit 65a3526, not current
implementation progress. Original evidence remains unchanged.

This is an implementation handoff, not a product activation or task exit.

## Required user journey

An ordinary prepared Python producer owns immutable completed observation files.
A finite native invocation reads a specifically granted directory, validates a
complete object, stages permitted bytes, and commits physical receipts with
typed retained observations through the existing Store writer. A cold reader
inspects those facts without the producer or its source directory. Ordinary SDK
code suffices for production; native consumption is needed for canonical
validation, physical replay identity, and atomic durable receipt publication.

## Existing contracts and implementation

The governing D22 sections are `docs/baseline/TDD_FINAL.md:778–820`. The referenced
`docs/baseline/schemas/observation-storage.schema.json` contains Source, Manifest,
Receipt, Cut and Segment definitions. Only Source permits `FILES_COMPAT/1`.
Manifest has **constant `INDEXED_BATCHES/1`**. The schema does not define segment
framing, a completed FILES_COMPAT file envelope, an event-key qualification
envelope, or a pinned supported OpenLineage event/facet schema. D22 explicitly
says an OpenLineage COMPLETE event is not a storage seal.

The live `schemas/records.schema.json` observation record is a native observation
of kind CAPTURED_FILE/PINNED_REMOTE/CONTEXT/CLOCK/COMPLETENESS/ENVIRONMENT. It is
not an OpenLineage RunEvent or a completed-file wire envelope.

Source inspection found existing producer-owned keyed discovery in
`flow-store/src/expansion_discovery.rs` and `discovery_publication.rs`. This binds
task-produced rows to completed native producers and publishes immutable
discovery, subsequently used by expansion. It must remain separate. Task-log
capture/replay similarly proves diagnostic bytes, not an external event channel.

LF-T003 supplies bounded canonical JSON and native typed record infrastructure.
LF-T005 supplies the fenced writer, immutable records, facts, intent receipts,
read projections and explicit lf/2 semantic capability gates. LF-T035 provides
diagnostic retention/redaction; its broader qualification is still incomplete.
None of these supplies the missing completed-observation wire contract.

## Resolution needed before semantic publication

Select/review the local producer wire profile, specifying:

1. Exact framing and canonical event schema/version, including frame boundaries,
   required/optional/null fields and bounded opaque optional facets.
2. How complete bytes are authenticated: immutable producer envelope, final seal
   or an explicitly authorized external immutable manifest; its publication
   order and replacement/amendment rules. Do not reinterpret INDEXED_BATCHES as
   FILES_COMPAT or infer completion from filename/mtime/RunEvent COMPLETE.
3. Qualified producer/generation/event-key location and version/scope semantics.
4. Immutable object-version construction and lifecycle semantics binding source
   scope/channel, locator, file identity, byte range and digest. Digest alone is
   not physical occurrence identity.
5. Explicit raw/sanitized retention policy, semantic capability gate, and the
   corresponding typed registration and retention-root contract.

The task asks that a new wire contract be independently reviewed before default
activation. No candidate format is silently selected here. This is a concrete
wire-contract gap, not a claim that unrelated 100k/200k writer failures block
all observation implementation.

## Independent implementation in this branch

`flow-runtime/src/observation/files.rs` implements direct-file read-only capture
under a held directory descriptor, exact caller-supplied byte count and SHA-256,
pre-growth byte admission, a shared nonrenewing capture-work allowance, and
held-inode/current-entry rechecks. It rejects traversal, links, hardlinks and
nonregular files. Failures use bounded static error codes without locator text.
No source mutation handle, lock, acknowledgment file or source deletion exists.

This API intentionally returns **captured bytes, not a completed observation**.
It has no receipt writer, parser, discovery cursor, CLI route, producer helper,
managed-byte installation, retention root or durable failure outcome. It is not
the requested complete LF-T055 journey and is not ready for MAIN integration as
that capability. Its budget covers byte capture only, not future parsing,
canonicalization, staging or Store proof. Local regular-file IO is synchronous;
this does not establish a hard wall-time bound for arbitrary filesystems.

The held root is the scope identity; renaming its parent path does not retarget
the handle. Same-UID malicious mutation isolation is not promised. Linux may
update access time on read according to mount policy; code never explicitly
changes source timestamps or permissions. Capture recheck is not a transaction
with a concurrent external producer.

## Remaining acceptance

AT-F05, PB-07 and PB-10 remain NOT_RUN for the product journey. All LF-T055 RP
obligations and LF-DX018 remain open, including atomic physical receipts,
multiplicity, qualified event conflicts, crash/lost-ACK replay, durable cuts,
retention/deletion integration, aggregate composed budgets, cold native
inspection, and prepared credentialed ordinary-Python producer coverage.
LF-T056/T057 own later projection/object-source work; this contribution does not
close those or the full automation/refscheme/object-version obligations.
