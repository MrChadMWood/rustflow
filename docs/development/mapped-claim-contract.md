# Private SQLite mapped claim, hold and fixed result

This is a private contract for the bounded S11/S15 fixture, not a public
execution route or acceptance of either full case. [Format 73](scopes/store.md#private-sqlite-mapped-admission-format-73)
remains epoch-zero-only. Even a valid fixture proof cannot claim its row on that
format. The isolated Linux format-74 successor is selected only by the
`flow-store/sqlite-mapped-claim-candidate` feature. Formats 72, 73 and 74 are
mutually exclusive. There is no migration, and the default remains format 70.

## Authority

1. **Locate, do not authorize.** Use the stable operation key to read the exact
   immutable `mapped_admission` row. The saved BLOB, an invocation ID, a request
   replay, a BLOB digest and a worker registration are not claim capabilities.
2. **Verify independently.** The trusted origin verifier reopens the pinned
   workspace cut and checks the accepted receipt, materialization, selected
   port/partition, result identity and exact value. It verifies the designated
   source, entry, interpreter/bootstrap and loader against the retained loader
   pin, not against request-supplied facts. It obtains the destination from the
   deployment's independent configured mapping, and the worker from its trusted
   launcher binding. Recompute the exact loader handoff from those authenticated
   inputs and compare every byte to the stored BLOB. Different bytes that happen
   to name the same native invocation are a conflict. Missing cut, source, loader
   observation, scope or launcher binding is a refusal, not an unconfigured
   fallback. Slow readback and loader checks stay outside the SQLite writer lock.
3. **Join at claim.** The verifier alone constructs a non-serializable
   `VerifiedMappedBinding` for `(deployment, operation, derived invocation,
   exact verified BLOB, configured WriteSet, selected worker incarnation)`.
   The first slice needs one deployment-owned loader/scope configuration
   immutable for that active incarnation, and a proof tied to the selected
   launched worker. Do not treat a file path, a self-described capability or an
   ABI string as that proof. If authority can change in place, a future design
   must fence its revision in the claim transaction as well; do not enable
   dynamic reload for this slice.
4. **Arbitrate once.** A dedicated private `ClaimRoute` / `AttemptOrigin` joins
   the proof in the existing `claim_inner` transaction. Recheck active
   deployment, exact operation row and BLOB, full invocation, guard, declaration
   and ready/epoch-zero/no-attempt state before insert. Keep the common checks
   for worker registration, present placement policy, readiness and reservations.
   The fixture's unplaced row must refuse under a configured placement policy;
   there is no policy override for mapped claims. Use `check_claim` and `reserve`,
   not a new lock, scheduler or generation space. Admission checks queued
   declarations; at claim only an **unreleased reservation** excludes an
   overlapping writer. A declaration alone is not a lock. Commit one native
   epoch-one attempt, invocation transition and reservation together or none.

The format-74 fixture admits directly into a fresh, versioned SQLite WAL file
and uses the same attempt-insert seam as `claim_local_executable_origin`.
Format 73 retains its separate refusal and unversioned lab control. The test
harness's second independently checked loader file and its preselected worker
registration are trusted fixture inputs only. They do not implement a
production verifier, authenticate IPC or start a worker body.

## Exact successor boundary

| Boundary | Format 74 |
| --- | --- |
| SQLite format | Keep the mapped BLOB and operation index, reserved run prefix, declaration and `origin_required = 1` with null `executable_origin`. Allow only `ready/0 → claimed/1 → held/1`. Preserve all other invocation columns and the no-replacement rule. Replace the absolute mapped-attempt refusal **only in the successor** with a first-attempt check: same binding/invocation and active deployment, registered worker, epoch one, initial dispatch state, no other attempt, placement override, named link or gate. SQL constrains durable structure, not external authentication. Protect the mapped binding, declaration, attempt and reservation from replacement/deletion and permit only lease-deadline and lifecycle changes. Both writable and read-only attachment validate the exact catalog and binding/attempt/reservation join; a half-join or invalid lifecycle is a format error. Restore and activation remain refused for mapped data. |
| Common claim | Guard all generic discovery, claim and submission as today. Add the typed route **and** check it at `begin_attempt_until` so a replacement entry cannot bypass it. Do not widen the existing scalar/named origin routes or accept a `CheckedMappedInput` as this authority. Exact admission replay may return the existing ID, including after claim when the successor join is valid; it must not reset state or return a fence. No retries, new epochs, repeat, generic cancellation or automatic recovery release. Keep `recover_expired` and hold inspection; refuse generic `release_stopped_and_assessed` for the mapped prefix at `hold::match_release` until separately reviewed. |
| Readback and hold | No extra receipt: the operation row joined to the epoch-one `attempt` and `write_reservation` retains operation, deployment, exact BLOB, invocation, worker, attempt and generation. A private point read after simulated reply loss matches the exact verified binding and reports attempt, worker, generation and hold state, **not** a live handle or a fence. Only a successful claim returns the fixture's private wrapper around the native `Admission`. While the native lease is live, uncertainty leaves the reservation unreleased; after expiry native recovery holds it, without replay. Generic `complete` refuses even with the original fence. |

Any actual dispatch requires a separate trusted launch handoff rechecking the
exact binding, live fence and launcher identity. Mapped completion would
require an explicit private authority at `complete_with`, validating the
same join and allowed outcome before reusing native fenced acceptance. Neither
a loader probe nor a generic success proves definitive effects at the sink.
Format 74 itself still implements no mapped launch, completion or hold-release
authority. The following test-only bridge does not change that format.

## Private fixed-observer launch fixture

The fixture owner provisions the immutable loader selection from the second,
independently checked loader export and the configured destination
(`fixture-business-sink`).
Separately, the fixture launcher directly starts one fixed observer entry in
the running Linux test image (`/proc/self/exe`), following the native frontend
helper's inherited socket-pair pattern. The opposite end is passed only at
spawn; the greeting marks readiness on that owned connection, not a claim
that a named or discoverable peer is trustworthy. The launcher registers a fresh
worker incarnation for that exact child. A worker string, even for the same
logical slot, cannot select an endpoint.

The adapter joins the selected worker and loader to the typed
`VerifiedMappedBinding` before claiming. Only the original successful claim
can move its private `LiveMappedClaim` with the selected endpoint into delivery.
Immediately before the one nonblocking send, the native immediate transaction
rechecks the active deployment, exact binding/BLOB and declaration, the
unreleased reservation and exact attempt/worker, current placement, and the
full live native fence using the current store clock. It does not renew the
lease or wait for the child under the writer lock. The child receives the
original BLOB bytes, checks the bounded canonical input against the digest
provisioned at startup, and reports their length and digest; the launcher
requires the exact bounded reply, EOF, and a clean exit. The child never imports
the mapped callable, executes user code, opens a store, or contacts the
configured destination.

Neither that observation nor a missing or malformed reply is acceptance.
The attempted send consumes the endpoint even on uncertain delivery; there
is no second send, worker fallback, or claim reconstruction. The reservation
stays unreleased under the original lease; ordinary expiry changes the
attempt to a hold, with overlap still excluded. Reopened provenance and
admission replay remain passive. The fixture is not a transport/authentication
contract for an independently launched worker or arbitrary mapped code.

## Private fixed managed result (format 75)

Linux `flow-store/sqlite-mapped-result-candidate` reuses the format-74 claim
implementation but installs a distinct format-75 catalog on a **fresh** file.
Selecting the claim feature alone still selects 74. Neither can attach the
other's file; there is no migration. The default remains 70 and format 73
remains admission-only.

The same fixed child and inherited endpoint have a test-only result mode.
The launcher sends the exact BLOB and the bounded canonical selected text bytes
from the reviewed fixture. The BLOB carries the selected **value digest**, not
the bytes. Both peers verify the selected bytes against that pin, and the child
computes one deterministic integer (the first 48 bits of their SHA-256). The
parent checks the bounded reply, EOF and clean exit against that exact value.
This is a native managed inline return, not a materialization, authored body,
checkpoint, destination delivery, or external effect. Missing or truncated
reply never produces a prepared result or a second send.

Only the original typed live claim and its confirmed child reply can make the
one-use completion proof. Native `complete_with` checks the exact command and
bundle, deployment, invocation, BLOB, declaration, selected worker, first
attempt, reservation generation, current placement and live native fence in
its existing writer transaction. It accepts only that successful bundle.
The commit key binds the full fence, generation and exact BLOB digest. The
transaction inserts the native receipt/bundle and the ordinary outbox event,
then releases the same reservation and transitions the attempt and invocation
to accepted. The order is specific to this route so the format's release
trigger can require the attached acceptance row. Failure rolls back every
change. Nothing permits release from a hold, generic completion with the
original fence, or another attempt.

The private operation-key read is passive. It matches the checked loader and
scope, rejoins the terminal attempt/reservation and checks the exact native
receipt and current canonical bundle. There is no second receipt or writable
replay. Attachment validates the same durable join, including the outbox row,
result bytes derived from the selected value pin, and the original commit
identity. A lost commit ACK can therefore return only the original native
receipt; no terminal row means no terminal evidence and grants no action.
The original lease and recovery hold remain authoritative in that case.
No production proof mint, installed selector, mapped restore/activation or
public route is introduced.

## Reproduce

Use a fresh private scratch directory and set `RF_MAPPED_ORIGIN_PYTHON` and
`RF_MAPPED_ORIGIN_WRONG_PYTHON` to reviewed absolute CPython paths with distinct
ABIs. Run the steps in order; the independent loader check is after the
format-73 and format-74 admissions have committed and closed.

```sh
set -eu
scratch=$(mktemp -d /tmp/opencode/r32-mapped-claim.XXXXXX)
export TMPDIR="$scratch" CARGO_TARGET_DIR="$scratch/target"
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_INCREMENTAL=0
export RF_MAPPED_ORIGIN_FIXTURE="$scratch/workspace"
export RF_MAPPED_ORIGIN_CHECKED_INPUT="$scratch/admission.json"
export RF_MAPPED_ORIGIN_REVALIDATED_INPUT="$scratch/revalidated.json"
export RF_MAPPED_ORIGIN_CLAIM_DATABASE="$scratch/format73.sqlite"
cargo test --offline --locked -j1 -p flow-store --lib sparse_port_planner \
  -- --include-ignored --test-threads=1
cargo test --offline --locked -j1 -p flow-cli --bin flow-local \
  mapped_native_loader_checks_retained_origin_and_exact_accepted_input -- --ignored --test-threads=1
cargo test --offline --locked -j1 -p flow-store --features sqlite-mapped-admission-candidate \
  --lib mapped_claim_persist_format_73 -- --ignored --test-threads=1
RF_MAPPED_ORIGIN_CLAIM_DATABASE="$scratch/format74.sqlite" \
  cargo test --offline --locked -j1 -p flow-store --features sqlite-mapped-claim-candidate \
    --lib mapped_claim_persist_format_74 -- --ignored --test-threads=1
RF_MAPPED_ORIGIN_CHECKED_INPUT="$RF_MAPPED_ORIGIN_REVALIDATED_INPUT" \
  cargo test --offline --locked -j1 -p flow-cli --bin flow-local \
    mapped_native_loader_checks_retained_origin_and_exact_accepted_input -- --ignored --test-threads=1
cargo test --offline --locked -j1 -p flow-store --features sqlite-mapped-admission-candidate \
  --lib mapped_admission -- --include-ignored --skip mapped_claim_persist_format_73 --test-threads=1
export RF_MAPPED_ORIGIN_CLAIM_DATABASE="$scratch/format74.sqlite"
cargo test --offline --locked -j1 -p flow-store --features sqlite-mapped-claim-candidate \
  --lib mapped_admission -- --include-ignored --skip mapped_claim_persist_format_74 --test-threads=1
export RF_MAPPED_RESULT_DATABASE="$scratch/format75.sqlite"
cargo test --offline --locked -j1 -p flow-store --features sqlite-mapped-result-candidate \
  --lib mapped_result -- --ignored --test-threads=1
cargo test --offline --locked -j1 -p flow-store --test mapped_claim_format_boundary -- --ignored
for candidate in sqlite-deferral-candidate sqlite-mapped-admission-candidate \
    sqlite-mapped-claim-candidate sqlite-mapped-result-candidate; do
  cargo test --offline --locked -j1 -p flow-store --features "$candidate" \
    --test mapped_claim_format_boundary -- --ignored
done
```

The controls cover substituted loader/ABI/input, changed bytes with the same
invocation, wrong configured scope, unknown operation/worker, different or
inactive deployment, change to current placement, ordinary and replacement
claim refusal, active and held overlap, disjoint claim, rollback at reservation
insert, and stale renewal after native hold. Format 74 exercises two writers
with separately registered workers and one winner, exact reopen, corrupt joins
even with the expected catalog, and commit/ACK uncertainty with all writers
closed. Exact admission replay returns only the ID before and after hold.
The format-73 tests still check epoch-zero persistence and refusal; earlier
readers refuse the actual successor file.
The launch tests (filter `mapped_launch` for a focused rerun) use fresh
format-74 files with the same checked producer inputs. They cover one real
observer, naturally elapsed lease and native hold,
substituted loader and worker, an expired but not yet recovered fence,
competing claims, and a truncated reply after the child consumed the whole
valid BLOB. Reopening after that lost observation gives history, not a new
launch right. None of these tests activates an installed or public route.
Format 75 additionally checks selected-value substitution, wrong worker,
deployment, attempt, epoch, generation, bundle and ordinary route, stale
and held fences, rollback after receipt insertion and reservation update,
receipt recovery with all writers closed, immutable terminal rows and
attachment refusal of a self-consistent substituted bundle under the exact
catalog. Format 70 and the older candidates refuse the actual terminal file.
