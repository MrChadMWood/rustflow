# Captured blueprint schema generation adaptation

This source-controlled recipe records the already implemented LF-T012 native
blueprint provenance contract, under RF-SDK-FIRST-002 and the retained adopted
authoring requirements. It introduces no new product grammar or authority.
`docs/formats/blueprints.md` describes the current native construction boundary;
`crates/flow-model/src/blueprint.rs` owns native validation.

The authorized schema additions first appeared in `baab7fa` and `1def888` without
regenerating provenance. The predecessor full generated set at
`b84ce877b317175442c5e4aa8189039797bacf58` matches its preserved provenance;
its records schema SHA-256 is
`17e937e10493d39f3b61f768fccaf22e5337e5ee8c52a384a0808d23a0237aa3`.
The reviewed successor records schema SHA-256 is
`3214d0873833777f147e9d1fd5fccbebd5b71005e879e59cb7719054cbf963b5`.
Those original bytes and the complete predecessor set are retained in
`ownlogs/management-20261111/contract-lineage01/`; neither is a new baseline seal.

## Exact additive recipe

`schemas/blueprint-provenance-defs.json` is a generation input, not a standalone
record schema. Its ten definitions are the exact JSON values of the reviewed
successor's `Blueprint*` definitions. Their local references resolve within the
central records schema, including its existing `Value` and `OutputContract`.
With `blueprint_provenance=True`, the importer prepends those definitions and
adds the optional Definition payload property `blueprint_provenance` referring
to `BlueprintProvenance`. No required Definition property changes. Removing
precisely this property and these definitions yields the exact predecessor JSON
value. Canonical importer indentation changes presentation, not wire meaning.
Existing field shapes and limits are deliberately unchanged (including the
output-binding array's existing minimum of two items, not a new maximum).

JSON Schema shape is not native semantic validation, capture/effect permission,
validator approval or publication authority. Native checks retain coordinate,
path, digest, port, graph, capture and validator-evidence consistency and bounds.
Absence remains distinct from null. Standalone lf/1 record version, workspace
lf/2, domains, joins, generation/cohort adaptations and their scoped holds are
unchanged. No semantic-identity descriptor work is incorporated. B01–B06,
PSC-001, LF-T013/Q11 and release gates are not closed. The owner license label
remains AGPL2; exact text and redistribution clearance remain LF-T045 work.

## Installation lineage

Do not replace a provenance hash to authenticate the mismatched installation.
Preserve current bytes and all seven outputs plus provenance first. Verify the
isolated ownership base, preimages and complete predecessor output hashes, then
restore only the explicitly enumerated generated paths from that matched set.
Run `python3 -B tools/import_contracts.py`: its unchanged prior-output preflight
must succeed before installation. It derives successor hashes from baseline and
current amendment/component inputs, with provenance installed last. A pending
marker means interruption, not permission to delete the marker alone: restore a
matched output/provenance set before clearing it and retrying. Individual file
replacement is atomic; the complete installation is not crash-atomic.
