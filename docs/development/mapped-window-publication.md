# SQLite mapped-window publication

The installed `flow mapped` window commands support an explicitly selected
civil-day output in a fresh ordinary Linux SQLite deployment, alone (v1) or
with one unpartitioned sibling (v2). Version 3 selects two or more civil days
of the same asset in one month and one unpartitioned sibling. The commands continue to run and inspect existing
scalar-only and single-output profiles with unchanged pins and receipt
projections. `flow materialize` is not a substitute for the mapped civil
output coordinate.

The [registered sparse time×region input](../runbooks/local-windows.md#bind-a-registered-hourly-week-for-one-renamed-region)
composes native sparse TimeWindow selection with an exact registered
singleton static rename. It can run without publication or feed the existing
v3 slots with the independent publication month below. It does not open
legacy publication versions. The output contracts and native claim
boundary do not change.

## Implemented native boundary

`SqliteTaskStore::submit_mapped_window_sink` accepts a trusted planner
declaration in a fresh ordinary Linux SQLite deployment. It builds a closed
graph consisting of one sink and its exact named scalar roots (one root per
input, no other tasks or control edges). The transaction inserts the roots,
sink, sink predecessor list, and sliced required-output and write declaration,
then seals the versioned request in the ordinary input-plan field. A failure
sealing or revalidating the graph rolls back all writes. This does not reserve
a live generation. Subsequent generic graph submissions or placement changes
cannot extend the sealed graph.

The retained request includes the graph revision, both input mapping pins,
named DATA bindings, asset, selected day, anchor and TZif proof inputs. Its
canonical digest is the native plan revision. The store checks the day in the
anchor month, resolves both midnights with the exact TZif, and derives the
coordinate from a singleton output space with `calendar_digest` and
`day_start_local` axes. The stable write-slice key is `civil-day:<local start>`
under the canonical asset key, independent of request revision and the
calendar horizon. `read_mapped_window_sink_pin` rechecks the sealed request,
invocation rows, contract and write declaration in one read-only cut for the
exact incarnation and revision. This returns a **requested slot**, not an
accepted materialization. It never reads the CAS.

Generic claim still denies the sink a fence, even when it appears ready.
`claim_mapped_window_sink` requires the exact read-back pin and incarnation.
The SQLite claim transaction re-resolves the pinned calendar and graph, checks
every named root's original successful same-incarnation inline scalar receipt,
and binds those receipts and the civil reservation generation to the original
sink attempt. This native subset allows at most 512 bytes per scalar result
bundle. A missing or failed input cannot start the sink.

`complete_local_materializations` verifies at most 64 KiB of managed local
bytes outside SQLite. Inside the acceptance transaction, the store checks the
live fence, re-resolves the pin and exact output, then compares the original
generation and admission commitment to the current DATA receipts. Acceptance,
scope release and the outbox event commit together. Failed acceptance cannot
create coverage. An exact successful replay compares the original receipt and
bundle without reading the CAS. Generic sliced output, protected, restore and
activation restrictions remain unchanged.

`read_mapped_window_sink_evidence` reads the requested slot, named scalar
input receipts and only the actual accepted materialization, with its original
fence and commit, in one native snapshot without CAS access. `inspect-window`
checks the exact profile/graph pins and incarnation against this cut.

## Installed version 1 boundary

1. **Plan one slot.** Add an opt-in publication to the owner-private window
   profile: one asset key and a local epoch-second at midnight for one
   selected day in the anchor month. Require that the consumer declares
   exactly that asset and consumes only the selected inline scalar roots,
   including one unpartitioned side. This preview takes inline sparse
   membership (no live registry dependency) and does not admit added tasks,
   control edges, subsettable tasks, codecs, configured placement or retries.
   Resolve the day against the same pinned TZif, using the
   native unique-boundary resolver and its horizon check. Keep the current
   selected sparse input slots and the independent unpartitioned side edge.
   A day outside the anchor month, a non-midnight, or an unproven or ambiguous
   day boundary is refused before creating the run.
2. **Resolve identity, then pin.** Native preparation constructs `AssetCoordinate` with the
   canonical asset-key ID, preview deployment scope and a `PartitionCoordinate`
   with exact output space revision and tagged `day_start_local` integer.
   This is an output space, not the input-window source or the mapping's
   month target. Bind its revision to the approved civil output definition
   (including calendar identity) and retain the full coordinate and exact UTC
   intervals. Derive the operational slice key from the asset's logical
   civil day, not from a profile, graph, membership, horizon, attempt, or
   deployment incarnation. Two versions requesting the same asset and day
   must conflict. In this slice, accept only one approved calendar definition
   and daily grain per output asset; do not accept repartitioning or overlapping
   calendars for that asset. Derive the binding from the asset coordinate,
   native plan revision and consumer slot. Bind the requested coordinate and
   calendar proof via the canonical native request, without a digest cycle.
3. **Consume only the exact native admission, not a bypass.** Claim the sink
   only after all exact predecessors
   have accepted successfully; verify that one sink's retained publication pin
   and write declaration before acquiring the generation. Use the same
   mapped-pin validation at resume, claim, acceptance, and retained-history
   reads. The native mapped-specific checks leave `coverage::check_pin` and
   its standalone/protected restrictions closed. Inactive copy and activation
   remain refused.
4. **Accept on the original attempt.** Let the ordinary worker deliver the
   pinned scalar arguments as today and the sink return one `bytes` value
   (up to 2,048 bytes on the installed inline wire). Stage bytes
   outside the transaction. Use `complete_local_materializations` with the
   same live fence and exact slot to verify bytes and atomically accept the
   receipt, coverage and outbox. Missing/foreign coordinates or a stale fence
   cannot accept. Failure does not publish; ambiguous loss preserves the
   original hold. No automatic rerun, destination effects, siblings, or
   optional/empty outputs in this slice.
5. **Read the same cut.** Extend `inspect-window` to resolve the retained
   publication and all original input receipts in one read-only snapshot.
   `requested_coverage` names the one exact coordinate even before completion.
   `accepted_coverage` is an empty list until the sink has a successful native
   bundle matching the retained slot. Only then emit the original fence/commit,
   coordinate, binding, native materialization ID and artifact reference,
   derived from the accepted bundle, not from task success or the request.
   No graph, worker, CAS read, or latest-materialization lookup is necessary.

The focused `ordinary_monthly_window` installed selector uses two distinct New York fall-fold instants and a
scalar unpartitioned side input in the existing installed monthly fixture.
Select November 3, 2024 as the one civil output day and assert its exact
25-hour UTC span. Stop before the sink acceptance and inspect one requested
slot and no accepted coverage. Resume and inspect the accepted slot with graph
and CAS offline; repeat inspection and verify receipt identity. A terminal
input failure keeps actual coverage empty. A different day/profile/revision,
stale fence, and a whole-asset or same-day conflicting writer must fail
without granting a second publication or changing the original history
(stale fence and conflicting writer controls are exercised natively).
Other days, multiple/mixed outputs, PostgreSQL and broader R32-D are not
covered by that first proof.

## Installed version 2: civil day and unpartitioned sibling

Use profile `version: 2` and replace `selected_publication` with:

```json
{
  "selected_mixed_publication": {
    "civil": {"asset": "daily:total", "day_start_local_seconds": 1730592000},
    "unpartitioned_asset": "summary:total"
  }
}
```

Use the same mapped input projection and unpartitioned DATA edge. Keep the
exact scalar roots and declare both distinct asset keys on the sink task.
Return a dict keyed by the two declared asset keys with `bytes` values
(2,048 bytes combined on the installed worker wire). Both are required.
The input mapping pins are the scalar-profile pins; a new graph revision and
`mapped_window_sink_v2` envelope bind the full publication and output
contract. This uses the existing claim table: one immutable commitment binds
the fence, reservation generation and exact original DATA receipts. Both
asset coordinates and their bindings are distinct. The day takes the same
logical slice as v1; the sibling takes its whole asset.

`bind-window` and `inspect-window` show two named `requested_coverage` rows.
`inspect-window` shows either no accepted rows or two named rows with the same
receipt and separate bindings, materialization IDs and artifact references.
The worker's versioned mapped request uses the stock asset-keyed bytes reply.
All keys must match before staging; both CAS installs and byte verification
must succeed before the native acceptance transaction can publish both slots,
release the shared reservation and record one outbox event. A malformed or
missing slot or interrupted staging leaves the original fence unresolved;
expiry holds it, without repeat permission. Bytes already installed by a
failed staging attempt may remain as unaccepted CAS objects, not coverage.

The v2 route remains ordinary owner-private SQLite only. It does not open
PostgreSQL, protected or standalone sliced publication, inactive restore,
arbitrary output shapes, multiple selected days, or optional/empty slots.
Run `tests/installed/ordinary_monthly_window.py <exact-wheel> --mixed-output`
for the scalar, v1 civil and v2 mixed journeys in one fresh installation.

## Installed version 3: two civil days and an unpartitioned sibling

Use an owner-private window profile (`0600`), with `version: 3` and this
selection instead of either earlier publication field:

```json
{
  "selected_two_day_publication": {
    "civil": {"asset": "daily:total", "day_start_local_seconds": 1730592000},
    "second_day_start_local_seconds": 1730764800,
    "unpartitioned_asset": "summary:total"
  }
}
```

This selects Nov 3 and Nov 5, 2024 in the pinned New York calendar. It does
not select Nov 4 or the interval between the dates. To select more days of
the same civil asset, add `"further_day_start_local_seconds": [...]` with
later local midnights in strictly increasing order, all in the same month
(at most 31 days in total). Each selected day is its own required slot;
the days need not be contiguous. An empty list is omitted, so a two-day
selection keeps its original pins. Use the same exact
scalar roots and independent unpartitioned DATA input as in v2, and declare
both distinct assets on the sink. Return a dict keyed by **output slot**,
not by asset name:

```python
return {
    "civil-day:1730592000": b"Nov 3",
    "civil-day:1730764800": b"Nov 5",
    "whole-asset": b"summary",
}
```

The `slot_key` is local to this exact bound plan. `bind-window` exposes the
three `requested_coverage` rows in date order then sibling order, with asset,
exact coordinate and binding; it does not authorize execution. The two input
pins are still the scalar input pins. Use the resulting `--window-pin`,
`--exact-input-pin` and `--plan-revision` with `run-window` and `resume-window`;
give both `--artifact-root`, and include `--incarnation` on resume.
With further days, the slot keys and `requested_coverage` rows list every
selected day in date order, then `whole-asset`.
`inspect-window` uses the profile, window and exact input pins, graph revision
and incarnation. It reports the request separately from actual accepted
coverage, including the exact original DATA receipts, even with the source
and CAS offline.

Version 3 can use the same owner-private `registered_source` as the scalar
monthly route. The complete profile list must equal the pinned sparse UTC
space; a dynamic membership value without a registered tuple is not an input.
The existing window pin binds the registry path and workspace, space,
membership revision and selected mapping. The existing v3 invocation binds
that pin, the independent exact input pin and the three output slots. There
is no second output contract or registry-derived coverage. Later membership
additions or retirements require a fresh selection and run; they cannot
relabel the original. With no access to the exact registered evidence,
`bind-window`, `run-window`, `resume-window` and `inspect-window` all refuse,
including for a settled run. This does not change the native retained pin
reader or offline inspection with the original registry available.

The v3 direct worker receives the exact slot keys and checks its declared
assets. The coordinator rejects a wrong version, duplicate, missing or foreign
slot, or a reply above 2,048 combined bytes, before the first CAS install.
The reply frame bound allows a full month of day keys with that byte budget.
Each accepted row names the same original receipt but has its own binding,
coordinate, materialization ID and artifact. Interrupted staging can leave
unaccepted CAS bytes, but cannot publish a subset, release the native
reservation or authorize a repeat. Expiry leaves the original hold.

Run `tests/installed/ordinary_monthly_window.py <exact-wheel> --two-day-output`
for the Nov 3 (25h), Nov 5 (24h), whole sibling and offline receipt proof,
including malformed-slot and partial-staging controls and all earlier routes.
Use `--registered-v3 candidate` to exercise the registered version, including
addition/retirement, a fresh selection, and crossed and unavailable evidence.

### Registered weekly input and an independent publication month

For v3 only, use the registered weekly scalar input profile (including the
unpartitioned `exact_input`). Keep the week anchor and `week_start`, omit
`preceding_months`, set `version: 3`, add the same
`selected_two_day_publication` shown above, and set
`"publication_month_start_local_seconds": 1730419200` for November 2024.
This is a separate local midnight on the first of the publication month. The
week can straddle months, and the output dates need not belong to the week.
The native month, not the input membership, bounds both output days, using
the exact TZif and horizon already pinned in the profile. Inline weekly
publication is not supported.

The registered weekly selection may be one-dimensional or use the registered
sparse time×region projection. For the latter, the unchanged window pin
includes the exact tuples, source and target regions, registered rename and
composed relation. The same exact named scalar roots, including the whole
side, feed the v3 claim; the region selects inputs, not output coordinates.

In addition to the unchanged weekly `window_pin` and independent
`exact_input_pin`, the bind emits `publication_pin`. It commits to the
validated month, calendar and three coordinates, independently of the inputs.
Supply `--publication-pin` on `run-window`, `resume-window` and
`inspect-window` as well as the usual pins. The native v3 plan still binds
both inputs and the full publication together. A different valid month or
registered space does not reopen the retained invocation. A missing or
crossed pin, an invalid month start or an out-of-month day does not admit a
write. Monthly profiles do not use the extra field or pin.

Run `tests/installed/ordinary_weekly_window.py <exact-wheel> --publication candidate`
for the registered New York 169-hour fall-fold week, unchanged v3 slot
identities, original stopped and accepted receipts, and the partial-staging
hold. The November v3 outputs are the same two slots and whole sibling as
above, not a new output contract. Use
`tests/installed/ordinary_sparse_region_window.py <exact-wheel> --publication candidate`
to exercise the same v3 slots with the exact sparse time×region inputs,
including the same-hour wrong-region, crossed-rename and partial-staging
controls. Omit `--publication candidate` for the sparse scalar journey.

### Composed R32-D journey

`tests/installed/project_d_mixed_partitions.py <exact-wheel>` composes these
pieces in one stock SQLite installation. A registered sparse time×region space
on a DYNAMIC hourly axis supplies 31 hourly tuples of one renamed region
inside the Wednesday-start New York week, including every hour of the
25-hour Nov 3 day (both 01:00 instants are distinct inputs) and none from the
second region. One consumer also reads an unpartitioned input and returns
five November days of `daily:total` (Nov 2, 3, 4, 5 and 29, via
`further_day_start_local_seconds`) and the whole `summary:total`, bounded by
the November publication month. A monthly input profile binds the same
day coordinates and slices. Requested coverage is read before execution;
actual coverage is empty until the single bundle is accepted, and an
interrupted publication leaves it empty under the original hold. A later
membership revision that retires one hour and adds another binds a fresh
selection with new pins and cannot open the original run.

### Native authority for version 3

The trusted Rust planner can use `MappedWindowTwoDaySink` with the first
`MappedWindowSink` declaration in `civil`, an explicit
`second_day_start_local_seconds`, optional `further_day_start_local_seconds`
and one `unpartitioned_asset`. The native
`civil.anchor_local_seconds` is the publication month start; for installed
weekly v3 it is not the input week start. The days must be strictly
increasing local midnights in that month (`MAX_MAPPED_DAYS`, 31, in total). They
share the civil asset and the exact TZif and horizon proof; both day boundaries
must resolve uniquely. The sibling must be a different asset. This route still
requires the pinned mapped inputs and independent exact side edge under the
trusted planner contract. No extra tasks, graph routes or outputs are admitted.

The store seals `mapped_window_sink_v3` through
`submit_mapped_window_two_day_sink`. A detached SQLite reader uses
`read_mapped_window_two_day_sink_pin` with the exact incarnation and plan
revision. The pin keeps every selected date and its UTC intervals, coordinate IDs,
bindings and logical `civil-day:<local start>` write slices, and a separate
whole-asset slot. Each day uses the same coordinate and logical write slice
that an individual v1/v2 request would derive for that date, but its binding
commits to the v3 plan. The legacy APIs cannot claim or read a partial v3 pin.

After the ordinary scalar roots accept, `claim_mapped_window_two_day_sink`
requires the full v3 pin. It binds the original named DATA receipts to one
attempt, fence and reservation generation covering every day and the whole
asset. Submit
one all-local required-output bundle through `complete_local_materializations`
on that fence (64 KiB combined native byte bound). The bundle must supply the
exact coordinate/binding pair for each day and for the whole asset; order is
not identity. No partial acceptance is possible. An incomplete or crossed
report does not settle the attempt, and lease expiry leaves its original
three-scope hold without requeue. A successful exact replay returns the
original receipt without re-reading the CAS. Native verifies byte references
and slot identity, not the business meaning of opaque artifact bytes.

`read_mapped_window_two_day_sink_evidence` reads the requested pin and original
DATA receipts with either no accepted coverage or one accepted receipt and
one materialization per requested slot. The accepted day rows match the exact pairs in
requested date order, with the whole-asset row separate. `mapped_window_two_day_sink_has_work`
is the resume probe for this exact pin, not a repeat grant.

The installed route adds no native authority. It does not open protected,
PostgreSQL, standalone sliced, restore or activation paths, or optional or
empty day slots.
