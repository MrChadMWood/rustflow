# On-demand read-only loopback inspection (development candidate)

The native `flow serve` command exposes a finite, explicitly requested local
inspection session. The engine does not depend on this listener. No Node, CDN,
plugin, worker, scheduler or writer is started by serving or querying it.

## Operator journey

Use an existing native workspace and its exact candidate profile. Create a private
directory **outside the workspace** for the new capability file, then run:

```sh
mkdir -m 700 /tmp/opencode/my-inspection-session
flow serve --workspace /absolute/workspace \
  --profile profiles/candidates/builder-linux.json --candidate-profile \
  --bind 127.0.0.1:8765 \
  --session-cap-file /tmp/opencode/my-inspection-session/capability.json \
  --session-ms 600000 --request-ms 2500 --cursor-ms 60000 --max-requests 1000
```

Open the printed `http://127.0.0.1:8765` address. Read the private file locally and
manually paste its `capability` value into the password field. The application
clears that field after connecting and keeps the capability only in page memory.
It never puts the capability in a URL, cookie, storage, access log or history.
Do not save/share the private file as evidence.

Read the workspace summary, or enter an ID from an existing run receipt. The
workflow command ID selects task completions, initial plan/construction, terminal
history, retained records and capture inventory. Each row has a keyboard-reachable
detail button and a text representation. Read source command outcomes, provenance,
retained logs, deletion previews and blob availability using the dedicated views.
For captured bytes, supply the selected workflow ID, native file-result or
source-snapshot record ID and exact blob digest from its retained record. Bytes
are delivered as an octet-stream attachment, never an application-origin document.
Only attachment responses use `sandbox; default-src 'none'`; the public app and
JSON retain the existing application CSP, including same-origin scripts/connects.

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
and an inventory over the native aggregate cap refuses. One opaque cursor at a
time stores only the query, offset, native workspace/incarnation/cut/profile and
expiry. No content guard lives between HTTP requests. Continuations reopen a
native Snapshot and require the exact context; concurrent changes return
`STALE_CURSOR` rather than mixing revisions. Cursor lifetime is the operator's
explicit `--cursor-ms`, without renewal and no longer than the session. This is
only an opaque continuation lifetime; each request's native Snapshot still has
the unchanged profile `reader_lifetime_ms`. Read the first page again after expiry.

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
With an explicitly prepared Playwright/Chromium path it also drives the real page,
keyboard authentication/detail, stored-script text rendering, download and rejected
cross-origin fetch. It installs nothing. Without prepared automation it records a
precise NOT_RUN prerequisite; TCP never substitutes for browser qualification.

These developer checks do not close LF-T037, LF-T038, Q29, AT-F04 or AT-X15.
Independent security review before integration, all selected browsers/platforms,
human keyboard/readability review, packet-level no-telemetry observation, full
prerequisite/native hostile-store gates and release/profile evidence remain due.
Source, assets, protocol, native read model or profile changes invalidate affected
build/HTTP/browser observations; retain failed and omitted cases explicitly.
