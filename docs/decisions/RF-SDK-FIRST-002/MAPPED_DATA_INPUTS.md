# Mapped DATA invocation successor

LF-DX008's adopted execution join extends an output binding with optional
`mapping_relation_id` and an invocation with optional nonempty `task_partitions`.
Omission preserves the prior Definition and Plan meaning and wire preimages.
An explicit null is never omission. Native whole-map admission precedes workflow
intent, including unselected entries. Each exact task override supersedes the
global default across planning, dispatch, scope, context, capture and replay.

Required workspace `partition-invocation:3` fences these meanings from version2
readers; physical SQL, lf/2 headers and standalone record lf/1 are unchanged.
No old store is relabeled or migrated implicitly. Matched old/new readers and
crossed refusal need actual populated-store evidence before acceptance.

This successor also stores workflow admission facts, intent receipts and metadata
projections with exact record-ID references for their scope's shared policy, Plan
and Run. The admission read row retains the full verified scope. Readers reconstruct
the compact form and compare all three copies with separate digests, while still
authenticating full scope payloads and their original births. Transaction accounting
counts one full row plus three compact copies; it does not change byte limits.

The named consumer binding retains the exact producer/output and registered
directed pair, including independent endpoint TIME identities. SOURCE children
prove at the original SOURCE cut; independent workflows use their own invocation
cut. Task/Result/check success and mapping registration do not grant publication
or whole-window completeness. New mapped/per-task invocations remain nonreusable.

Implementation authority comes from the adopted LF-DX008 contract and operator
direction. This document records the schema adaptation, not qualification.
