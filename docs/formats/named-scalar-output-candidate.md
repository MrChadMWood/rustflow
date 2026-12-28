> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Named scalar-port candidate boundary

LF-DX001 stabilizes the existing LF-T011 single named scalar port. The default
is `result`; `@task(output_name='answer', optional=True)` selects `answer` in
authoring references, native plan units, completion validation, persisted
provenance and source-free readback. Names are bounded ASCII identifiers under
the current scalar contract. Multiple ports and named/optional files remain
required LF-DX004 work; this boundary does not qualify them.

Result identity still describes content, independently of port or producing
attempt. Equal values through different ports share a ResultId while retaining
their distinct producer provenance. Optional ABSENT is explicit and has no
Result; PRESENT(null) and an empty managed file remain different states.

The native credential completion guard validates the declared name before any
completion digest. Restrictive credential mode still permits only the exact
declared null acknowledgement or failed empty slots. Provider reporting is
separate required LF-DX005 work.

## Actual candidate store compatibility

| Candidate | Exact SQL SHA-256 | Matching evidence/reader scope |
|---|---|---|
| Pre-named optional scalar | `7b5257e47939b229c2178e8c9bb6d7ed72110008feb28b344ebaf3e651135000` | `qualification/progress/LF-T011/optional-scalar-output-validated/` source manifest and archived binaries |
| Named scalar | `8e51c318e08cb65a3a8c2de435789e0beaf53999b179d6021fe79305d05dcb21` | Current `crates/flow-store/src/schema.sql`; successor evidence must bind these bytes |

The change replaces SQL `CHECK(output_name='result')` with a 1–1024-byte
constraint. Native scalar validation supplies the stricter name rules. The
projection is still keyed by producing command, so it represents one port per
attempt. Record-domain IDs and Result encoding have not been versioned anew.

`sqlite.rs::validate_schema` retains both exact SQLite schema signature and SQL
digest checks; workspace metadata also binds that digest. The current reader
refuses the old candidate with `UNSUPPORTED_STORE_SCHEMA`; there is no automatic
migration, fallback or workspace recreation. Preserve original workspaces,
receipts, SQL bytes and matching readers. Supported inactive import/upgrade
cases will be specified from actual retained candidates in LF-DX004/LF-DX025.
No supported historical-reader matrix or release compatibility is claimed here.

`test_store_cli.NativeStore.test_pre_named_candidate_schema_is_refused_without_mutating_stored_data`
reconstructs the exact old SQL (checking its retained digest), installs its
scalar-table structure in an owned disposable workspace, and checks native
refusal with all pre-existing stored file bytes unchanged and no WAL payload.
Read-only SQLite access can create WAL/SHM coordination sidecars. The initial
test incorrectly required an unchanged file-name set and failed on those
sidecars (one test, 0.576 seconds); its assertion was corrected to distinguish
coordination files from stored-data mutation. It never alters a user workspace.

The eight `test_named_outputs.NamedOutputs` witnesses were all required by the
retired LF-T011 recorder (`record_graph_progress.py --named-outputs`). Historical one-case reproduction and
the interrupted secret-suite run are retained as incomplete evidence; the old
optional-output receipt does not qualify the newer named-output bytes.
