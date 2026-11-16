# Product schema adaptation — explicit task-only plan units

Authority: adopted RF-DATAOPS-001 E03/E01/E06; LF-DX004; RF-DA-03/04.
Affected baseline joins: LF-T003, LF-T008, LF-T011, LF-T014, LF-T034; D03/D04/D05;
DX-AT-004 and the task-only contribution to DX-W01. No release/support or
performance gate is waived.

An explicit zero-output effect has an execution/control unit, not an invented
dataset named `result`. In the product implementation schema only, OutputUnit's
required `output_name` now permits string or null. All other fields remain
required and exact. Native validation restricts null-name units to empty-output
tasks, forbids expected ResultId or data REUSE/VALIDATE/PUBLISH, and retains
separate definition/environment/permission/acceptance gates.

This is additive to the independently approved empty-genesis correction in
`docs/decisions/genesis-candidate-null-context.md`. It does not broaden ordinary
candidate nullability, output slots, result identity or publication authority.
The deterministic importer applies genesis first and only this OutputUnit change
afterward. Its prior genesis output remains pinned by the historical SHA-256
`6469c33acb36ef1f30ff089bce1382559e4c56076d34ec68626b83e608192118`.
Source/baseline SHA-256 `cad1e266657738a2b79cbc61032420bf304205275fc81c84c1c190d3aca88022`
and the frozen baseline bytes remain unchanged. Product provenance records the
successor adaptation explicitly; this is not a baseline reseal or approval of
unrelated import changes.

Existing non-null OutputUnit canonical identities and all `localflow\0`/domain
identity bytes are unchanged. The current output-set store schema digest and
exact guard deliberately refuse prior candidate workspaces; inactive transition
and archive compatibility remain separately qualified work. No public format
freeze or universal historical-reader support follows from this adaptation.

The first full output-set integration correctly failed the old product-schema
provenance pin (one failure, 1,047 developer/native tests). That receipt is
retained unchanged. Successor evidence binds the reproducible product copy and
provenance, including negative controls rejecting unrelated/duplicate-key schema
overwrites. Passing behavior tests were not relabeled as aggregate success.
