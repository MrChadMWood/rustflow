# Private mapped claim successor proposal

This is a claim/hold contract for the bounded S11/S15 fixture, not an execution
route or acceptance of either full case. [Format 73](scopes/store.md#private-sqlite-mapped-admission-format-73)
remains epoch-zero-only. Even a valid fixture proof cannot claim its row on that
format. No persistent successor format number or implementation is approved here.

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

The private test hooks into the same attempt-insert seam as
`claim_local_executable_origin`; it uses the ordinary scoped reservation and
hold implementation. The laboratory imports real committed format-73 rows into
an unversioned in-memory database, not a migrated or attachable successor. The
test harness's second independently checked loader file is a trusted fixture
handoff only; it does not implement a production verifier or authenticate IPC.

## Exact successor delta for review

| Boundary | Proposed change |
| --- | --- |
| SQLite format | Allocate a separate opt-in exact schema/version, mutually exclusive with 72/73. Keep the mapped BLOB and operation index, reserved run prefix, declaration and `origin_required = 1` with null `executable_origin`. Allow only `ready/0 → claimed/1 → held/1` for the claim/hold slice. Preserve all other invocation columns and the no-replacement rule. Replace the absolute mapped-attempt refusal **only in the successor** with a first-attempt check: same binding/invocation and active deployment, registered worker, epoch one, initial dispatch state, no other attempt, placement override, named link or gate. SQL enforces the durable join, not external authentication. Protect mapped binding, declaration and attempt identity from update/delete/replacement (lease deadline and permitted attempt state transitions are the exceptions). Validate the binding/attempt/reservation join on attachment; a half-join or invalid lifecycle is a format error. Keep restore and activation refused for mapped data. No format-73 rewrite or upgrade. |
| Common claim | Guard all generic discovery, claim and submission as today. Add the typed route **and** check it at `begin_attempt_until` so a replacement entry cannot bypass it. Do not widen the existing scalar/named origin routes or accept a `CheckedMappedInput` as this authority. Exact admission replay may return the existing ID, including after claim when the successor join is valid; it must not reset state or return a fence. No retries, new epochs, repeat, generic cancellation or automatic recovery release. Keep `recover_expired` and hold inspection; refuse generic `release_stopped_and_assessed` for the mapped prefix at `hold::match_release` until separately reviewed. |
| Receipt and consumer | No extra claim receipt table: the operation row joined to the epoch-one `attempt` and `write_reservation` retains operation, deployment, exact BLOB, invocation, worker, attempt and generation. A private point read after reply loss reports that provenance/state, **not** live worker authority. Only the successful claim returns a private live handle around the native `Admission`; before any later dispatch it must recheck exact binding, live fence and launcher identity. An elapsed or lost attempt goes to the native hold with unreleased reservation. Generic `complete` continues to refuse even with the original fence. A later completion owner must add an explicit mapped private authority at `complete_with`, validate that same join and allowed outcome/bundle, then reuse normal fenced acceptance/exact replay and reservation handling. Join its receipt via the existing attempt and binding; no parallel acceptance stream. Neither a loader probe nor a generic success is evidence that a configured sink's effects are definitive. |

Approval requested **before** implementing a persistent successor or actual
dispatch: SQLite format/schema/attachment owner for the new exact format;
common claim, acceptance and recovery owners for the two guard seams and
receipt/hold behavior; mapped origin/loader and configured launch owners for
the trusted mint and live handoff. The fixture has no body dispatch, mapped
completion or mapped hold-release authority.

## Reproduce

Use a fresh private scratch directory and set `RF_MAPPED_ORIGIN_PYTHON` and
`RF_MAPPED_ORIGIN_WRONG_PYTHON` to reviewed absolute CPython paths with distinct
ABIs. Run the steps in order; the independent loader check is after the
format-73 admission has committed and closed.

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
RF_MAPPED_ORIGIN_CHECKED_INPUT="$RF_MAPPED_ORIGIN_REVALIDATED_INPUT" \
  cargo test --offline --locked -j1 -p flow-cli --bin flow-local \
    mapped_native_loader_checks_retained_origin_and_exact_accepted_input -- --ignored --test-threads=1
cargo test --offline --locked -j1 -p flow-store --features sqlite-mapped-admission-candidate \
  --lib mapped_admission -- --include-ignored --skip mapped_claim_persist_format_73 --test-threads=1
```

The controls cover substituted loader/ABI/input, changed bytes with the same
invocation, wrong configured scope, unknown operation/worker, different or
inactive deployment, change to current placement, ordinary and replacement
claim refusal, active and held overlap, disjoint claim, rollback at reservation
insert, one fence with durable provenance, and stale renewal after native hold.
The separate format-73 tests check exact reopen, refusal and admission races;
the in-memory proof does not qualify persistent successor reopen or races.
