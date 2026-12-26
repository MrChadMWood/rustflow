> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# On-demand read-only loopback inspection (development candidate)

The native `rflow serve` command exposes a finite, explicitly requested local
inspection session. The engine does not depend on this listener. No Node, CDN,
plugin, worker, scheduler or writer is started by serving or querying it.

## Operator journey

Use an existing native workspace and its exact candidate profile. Choose a
temporary parent **outside the workspace** for a fresh private directory. Do not
pre-create the capability file; `rflow serve` must create it exclusively.

```sh
session_dir=$(umask 077; mktemp -d "${TMPDIR:-/tmp}/flow-inspection.XXXXXXXX") || exit 1
rflow serve --workspace /absolute/workspace \
  --profile profiles/candidates/builder-linux.json --candidate-profile \
  --bind 127.0.0.1:8765 \
  --session-cap-file "$session_dir/capability.json" \
  --session-ms 600000 --request-ms 2500 --cursor-ms 60000 --max-requests 1000
```

Open the printed `http://127.0.0.1:8765` address. Read the private file locally and
manually paste its `capability` value into the password field. The application
clears that field after connecting and keeps the capability only in page memory.
It never puts the capability in a URL, cookie, storage, access log or history.
Do not save/share the private file as evidence.

Read the workspace summary, or enter a workflow command ID from an existing run
receipt. In **Task plan and observed disposition**, activate **Read first page**
to move focus to the results heading. Tab to a named task detail button and press
Enter to move to its detail heading. **Return to selected row** puts focus back
on that task's button. **Next page**, after the last row, moves focus to the new
results heading; use **Read first page** to restart. Editing the workflow, section
or row limit discards the previous page and its selection. A rejected or expired
page shows the error and asks you to restart rather than mixing cuts.

Detail separates the initial plan's action and eligibility from the observed
completion or an explicit terminal block. It shows the workflow, task command
and plan IDs, and the attempt ID and sequence when there is a receipt. No recorded
completion or terminal block at the cut is an evidence gap, not a verdict about
execution. Raw selected-row detail is also available. The legacy task-completion,
initial plan/construction, terminal history, retained-record, and capture-inventory
sections remain available. Read source command outcomes, provenance,
retained logs, deletion previews and blob availability using the dedicated views.
For captured bytes, supply the selected workflow ID, native file-result or
source-snapshot record ID and exact blob digest from its retained record. Bytes
are delivered as an octet-stream attachment, never an application-origin document.
Only attachment responses use `sandbox; default-src 'none'`; the public app and
JSON retain the existing application CSP, including same-origin scripts/connects.

Under **Accepted publication bindings**, activate **Read first publication page**
to focus the results heading. Read the acceptance head, read cut, root and policy
IDs, and the selected binding's asset coordinate (asset key, deployment scope
and partition), binding ID, materialization ID and result ID. The page shows
accepted references, not result contents or a current verdict. **Current health**
is `NOT_EVALUATED`. Tab to **Next publication page** and activate it to replace
the displayed binding. A stale acceptance pin clears the old page and reports
`STALE_CURSOR`; only an explicit first-page action starts another read.

On a visible accepted binding, activate **Read direct consumed inputs**. This
focuses the lineage heading and reads that exact materialization, even if the
acceptance head has advanced. The text identifies the materialization's producing
task, command and named output, and the retained proofs keyed by input name.
For a scalar input the proof includes the original producer command, attempt,
output port and result ID. Identical result bytes do not identify a port or
attempt. The dependency read cut is separate from the publication page's cut.
The view covers the whole producing task's direct data inputs; it does not
resolve today's inputs, assert upstream publication or health, or show
transitive lineage. No recorded inputs, unsupported reads and exhausted budgets
are distinct messages. **Return to accepted binding** restores focus to the
read button. Changing the publication page or forgetting the capability retires
an outstanding lineage response.

Press Enter in the native terminal, close its stdin, or allow the finite session
to expire. The listener closes, request-local readers drop, the in-memory cursor
expires and the capability file is deleted. Forget capability in the page clears
the browser credential but does not stop the native process. Abrupt process loss
(including default signal termination) cannot guarantee file deletion: the file
records PID, origin and wall-clock expiry for operator cleanup. No successor
instance loads/reuses it; exclusive creation refuses an existing file. Authorization
expiry uses monotonic time, not the file's wall clock. Remove a stale private file
only after confirming its process is gone. This command is not a daemon.

## Native authority and supported scope

Only `Snapshot` APIs are used. There is no separate SQL connection, read registry,
mutable store, CLI-execution delegate or HTTP-owned proof. A native read failure
remains an error code, not a synthesized success or missing/null substitute.
Inspection success does not change a stored workflow's execution outcome.

The selected workflow page and artifact route reuse the existing
`archive_workflow` read model, including its **ordinary-workflow/1** restrictions.
They do not broaden archive/retention/publication semantics. Unsupported dynamic,
reused, effectful or recovered archive scopes remain explicit native refusals.
There is no workspace-wide workflow enumeration primitive in the current native
reader; enter known workflow IDs. Initial/terminal history is not a complete
fact/event history. Full graph/control/history views remain LF-T038 work.
Old/default workspaces can return `UNSUPPORTED_STORE_CONTRACT` for deletion
preview and blob-availability views. The listener preserves this native hold;
it does not activate successor retention contracts. Capture inventory and selected
guarded artifact downloads use the supported ordinary-workflow reader instead.

Paging is presentation over an already bounded, proved native inventory, not a
scalable database page. No silent truncation: totals and next cursor are explicit,
and an inventory over the native aggregate cap refuses. The `task-dispositions`
section projects only the selected task paths and their plan units and observed
evidence from this inventory; opening a detail makes no additional request.
The `tasks` section still returns only completion receipts. One opaque cursor at a
time stores only the query, offset, native workspace/incarnation/cut/profile and
expiry. No content guard lives between HTTP requests. Continuations reopen a
native Snapshot and require the exact context; concurrent changes return
`STALE_CURSOR` rather than mixing revisions. Cursor lifetime is the operator's
explicit `--cursor-ms`, without renewal and no longer than the session. This is
only an opaque continuation lifetime; each request's native Snapshot still has
the unchanged profile `reader_lifetime_ms`. Read the first page again after expiry.

Publication paging instead uses `Snapshot::publication_page` as exposed by
`rflow asset published --limit …`. First request:
`{"query":"publication-page","limit":1,"after":null,"head":null}`.
Next request uses the native `next_after` coordinate and `head_acceptance` in
`after` and `head`. The browser requests one row at a time, with no prefetch.
The selector admits only the current map, optionally pinned to its exact head;
there is no browser historical or full-map mode. A continuation compares the
acceptance event, not just the root, so even a policy-only successor is stale.
Each response names its own read cut; reads with the same pinned acceptance can
have different workspace cuts if unrelated workspace activity occurred. No
workflow cursor slot is used. Row bounds include native `map_keys`, `query_rows`
and listener `ui_rows`; the existing byte and reader budgets still apply. Transfer
and display are bounded, but every successful native page still validates the
acceptance chain and whole map under that read's budget. This is not sublinear
inspection, and even small pages can refuse on native resource limits.

The on-demand request is `{"query":"materialization-dependencies","id":"<materialization ID>"}`.
It uses the same snapshot dependency reader and response as `rflow asset dependencies`
(without the CLI envelope). It takes no head selector and opens no catalog; the
request validates retained input proofs, not just matching result IDs. The native
work, row, byte and lifetime limits apply, plus the listener's `ui_rows` bound on
named inputs. This is an all-or-refuse response, not a partial list or cursor.

Artifact selection uses only native record/digest identities. The native handle
opens the selected bytes under its content guard; the response is admitted against
`query_bytes` before allocation, read under the native deadline, and checked against
the native digest. Files larger than that response budget return `RESOURCE_LIMIT`;
unbounded/large streaming download is not claimed.

Native SQLite `Snapshot` remains query-only with defensive/schema/path checks and
existing progress/work/deadline enforcement. Its WAL VFS can create/touch empty WAL
and shared-memory bookkeeping on cold reads. This is **not zero filesystem writes**.
The physical fixture retains exact before/after metadata and independently checks
all authoritative tables; `owner.lock`, source bytes, records and configuration
must remain unchanged. No workaround or second SQLite open was added to hide this.
The full T036 hostile-database/platform qualification remains a prerequisite gate.

## Wire contract and finite admission

| Method / target | Access | Result |
|---|---|---|
| GET/HEAD `/`, `/app.js`, `/app.css` | Public; absent Origin allowed | Embedded static whitelist |
| POST `/session` | Exact Origin + capability, JSON `{}` | Authentication status/expiry |
| POST `/query` | Exact Origin + capability | Native JSON read / stable error code |
| POST `/artifact` | Exact Origin + capability | Selected verified attachment / error |

No other routes exist. Sensitive GET, mutation endpoints, CORS preflight, redirects,
WebSockets, filesystem paths and arbitrary SQL are unavailable. See
[`inspection-query.schema.json`](../../schemas/inspection-query.schema.json) and
[`inspection-artifact.schema.json`](../../schemas/inspection-artifact.schema.json).
Sensitive requests must use exactly `Content-Type: application/json` and the
`X-Flow-Capability` header. `Origin` must be exactly the printed scheme/host/port;
absent, null, foreign and duplicate Origin refuse. Host must exactly match the
bound literal address/port for every route; header names are case-insensitive.
Only canonical `127.0.0.1` and `::1` binds are allowed, with an explicit nonzero
CLI port. Hostnames, wildcard/nonloopback/mapped addresses refuse. Forwarded
headers never influence authority.

The parser intentionally supports only HTTP/1.1 origin-form requests: at most
8192 header bytes, 48 unique ASCII header names, and `min(metadata_document_bytes,16384)` body
bytes. Duplicate headers, ambiguous Content-Length, Transfer-Encoding, Expect,
Upgrade, folded/control headers, encoded/absolute/traversal targets and queued
pipelining refuse. Connections always close after one request; late trailing bytes
never become a second request. Transport/authentication failures return the same
fixed response without workspace access. There is no whole-request timing
noninterference claim; capability comparison traverses all 64 positions.

One connection is serviced at a time with no application queue; OS listen backlog
is kernel-bounded. Header/body/response IO share an absolute request deadline.
Each native read reserves the unchanged profile reader lifetime from the remaining
request/session duration; native SQLite progress and artifact reads enforce that
same Snapshot lifetime. Slow unauthenticated connections can delay another browser
request until their deadline but never hold a workspace guard or owner lock.
The explicitly requested listener uses its own finite `--session-ms` lifetime;
each request timeout cannot exceed native `invocation_deadline_ms`, and the
native reader deadline is unchanged. Explicit request count cannot exceed
`ui_rows`. All limits are finite candidate parameters, not approved
release defaults. The fixed static assets are embedded at build time.

## Evidence and remaining gates

`tests/browser/security/loopback.py` exercises a fresh real native file-output
workflow, exact-Origin handshake/read, pages, HTML attachment, malformed HTTP,
cursor expiry, native/independent table state, stop and private-file cleanup.
It retains private fixtures under the system temporary directory by default;
set `FLOW_INSPECT_TEST_OUTPUT_ROOT` to an existing writable scratch directory
on a supported filesystem if the default is unsuitable.
With an explicitly prepared Playwright/Chromium path it also drives the real page,
keyboard authentication/detail, stored-script text rendering, download and rejected
cross-origin fetch. It installs nothing. Without prepared automation it records a
precise NOT_RUN prerequisite; TCP never substitutes for browser qualification.

Changing the scalar view or entity ID invalidates an outstanding scalar read;
its late result or error cannot replace the current detail or status, even if
the selection is changed back. Existing displayed detail remains until another
read or selection action replaces it. `tests/browser/views/workflow_navigation.py`
includes delayed-body controls for these races and for forget/reconnect.
Returning to a row or opening or leaving publication lineage also supersedes
pending scalar reads, so their late completion cannot move focus back to detail.

`tests/browser/views/publication_navigation.py` uses the same prepared browser
and native listener. It checks two one-row pages against native capture,
acceptance and CLI page receipts, exercises a policy-only successor and explicit
restart, and verifies ordinary selector and missing-capability refusals. Use a
private, owned `FLOW_PUBLICATION_FIXTURES` directory for its fresh fixtures.

`tests/browser/views/publication_lineage.py` prepares an accepted consumer of
one named output from a two-output producer. In real Chromium it compares
explicit reads to the native CLI, exercises a genuine empty input set, checks
keyboard return, and releases genuine pending responses after changing page
or forgetting the capability. It supports separate `prepare DIR` and
`browser DIR` phases for the prepared isolated runner.

These developer checks do not close LF-T037, LF-T038, Q29, AT-F04 or AT-X15.
Independent security review before integration, all selected browsers/platforms,
human keyboard/readability review, packet-level no-telemetry observation, full
prerequisite/native hostile-store gates and release/profile evidence remain due.
Source, assets, protocol, native read model or profile changes invalidate affected
build/HTTP/browser observations; retain failed and omitted cases explicitly.
