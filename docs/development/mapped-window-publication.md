# SQLite mapped-window publication

The native store can retain, claim and accept one mapped sink. There is no installed
publication API yet: the existing mapped-window commands run and inspect scalar
DATA edges only. `flow materialize` is not a substitute for a civil output
coordinate.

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

`read_mapped_window_sink_evidence` reads the requested slot and only the actual
accepted materialization, with its original fence and commit, in one native
snapshot without CAS access. This is a development library path, not an
installed `inspect-window` integration. The remaining integration must bind
the owner profile's mapped edges and calendar proof to the native declaration,
invoke the authorized bytes sink, and expose its verified history. The public
mapped publication commands remain disabled.

## Current limiter

- `ordinary_window::Profile::verify_inputs` excludes asset declarations.
  `Graph::build_with` in the ordinary runner installs one scalar/object return
  contract for the graph. `submit_local_preview_plan_with_inputs` retains its
  DATA edges, but submits no `required_outputs` or write set. Its verification
  requires `preview_retry::ordinary_route`, which rejects either one.
- `MaterializedOutputContract::new_scoped` can describe a sliced coordinate
  and write reservation. But SQLite `submit_materialized_outputs` only admits
  a sliced **standalone** output, excluding `local-preview-v1`,
  `local-materialization-v1` and trigger runs. `coverage::check_pin` repeats
  this restriction at acceptance and retained-history validation and also
  excludes predecessors. `submit_protected_materialized_outputs` explicitly
  rejects sliced contracts in production. An SQL scope insert or a scalar
  receipt relabelled with the requested partition would not be a valid
  publication.
- Existing installed `PreviewMaterialization::slot` creates coordinates with
  `partition: None`. Its graph submission also refuses asset subset
  selection with prerequisites. Changing that constructor or running an
  independent unpartitioned publisher after the consumer would not pin the
  selected coordinate and its exact DATA receipts to one native attempt.

## Prepared boundary

1. **Plan one slot.** Add an opt-in publication to the owner-private window
   profile: one asset key and a local epoch-second at midnight for one
   selected day in the anchor month. Require that the consumer declares
   exactly that asset. Resolve the day against the same pinned TZif, using the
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
   pinned scalar arguments as today and the sink return one bounded local
   bytes output under the explicitly selected output contract. Stage bytes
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

First qualification: use the two distinct New York fall-fold instants and a
scalar unpartitioned side input in the existing installed monthly fixture.
Select November 3, 2024 as the one civil output day and assert its exact
25-hour UTC span. Stop before the sink acceptance and inspect one requested
slot and no accepted coverage. Resume and inspect the accepted slot with graph
and CAS offline; repeat inspection and verify receipt identity. A terminal
input failure keeps actual coverage empty. A different day/profile/revision,
stale fence, and a whole-asset or same-day conflicting writer must fail
without granting a second publication or changing the original history.
Other days, multiple/mixed outputs, PostgreSQL and broader R32-D are not
covered by that first proof.
