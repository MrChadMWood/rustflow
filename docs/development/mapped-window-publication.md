# SQLite mapped-window publication (proposed next slice)

This is a design for the first R32-D publication slice, not an installed API.
The existing mapped-window commands run and inspect scalar DATA edges only.
`flow materialize` is not a substitute for a civil output coordinate.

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
2. **Resolve identity, then pin.** Construct `AssetCoordinate` with the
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
   mapped plan revision and consumer slot. Hash the canonical requested
   coordinate and its calendar proof into the window pin; derive the output
   binding after the effective plan revision to avoid a digest cycle.
3. **Add one native admission and validation branch, not a bypass.** In one
   fresh SQLite transaction, install the ordinary inputs, exact consumer DATA
   predecessors, retained canonical publication pin and the consumer's
   `MaterializedOutputContract::new_scoped`/`WriteSet`. Keep producers ordinary,
   with no output scopes. Claim the sink only after all exact predecessors
   have accepted successfully; verify that one sink's retained publication pin
   and write declaration before acquiring the generation. Use the same
   mapped-pin validation at resume, claim, acceptance, and retained-history
   reads. In particular, update `coverage::check_pin` for only this retained
   route and verify the pin is for this exact invocation. Leave existing
   standalone/protected restrictions closed. Validate the new binding and its
   original fences on inactive restore, or refuse copying the shape until that
   validation exists. Do not enable activation.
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
