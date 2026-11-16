# LF-DX007 — unevaluated VIEW declaration composition, asset-graph:2

This extends the accepted asset-graph:1 declaration lane. Optional `views` is omitted
when empty, preserving old Definition preimages. VIEW inputs are a canonical
unordered set of logical keys; duplicate keys reject. Expressions are nonempty
opaque text whose bytes are preserved, never parsed/evaluated or positional bindings.

VIEW descriptors retain requested/terminal keys, expression and declared input
keys, with OPAQUE_VIEW_NOT_EVALUATED and DECLARATION_ONLY. They grant no snapshot,
physical-read, observed-input or reuse authority and require opaque/noncacheable
consumers. Local managed producers reachable through aliases/views become ordinary
direct CONTROL prerequisites unless a direct DATA/CONTROL pair already suffices.
The native validator independently checks this contract and combined cycles.
Logical views never become tasks, attempts, materializations or Results.

Explicit registration uses existing VirtualMeaning::View and four ordinary fenced
registry members. Supplied input binding IDs are matched by declared key/meaning,
not list position or latest lookup. Source, owner, cutoff, content/birth and complete
input-closure checks remain independent. Public source-free inspection exposes
declared meanings/static footprints, not observed execution or selected values.

Required semantic asset-graph:2 fences unaware readers; SQL and stored legacy VIEW
records/identities remain unchanged. No migration, evaluator, checkpoint, provider
framework, implicit publication or Source continuation authority is introduced.
