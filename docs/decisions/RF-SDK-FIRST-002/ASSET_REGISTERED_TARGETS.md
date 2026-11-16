# LF-DX007 — exact registered metadata targets, asset-graph:3

Optional `asset_graph.registered` entries pin a local declaration key to an exact
existing binding ID, expected target key and scope. Empty entries are omitted;
preceding view/alias/managed Definition preimages remain unchanged. Required
asset-graph:3 fences unaware readers; SQL and portable asset records are unchanged.

A pin is a historical metadata leaf, even when PRODUCED. Its target_key must not
connect it to today's same-named producer. Opaque/noncacheable descriptors carry
the exact reference, not a Result or physical availability/snapshot/reuse guarantee.
No historical producer execution, latest lookup, materialization or evaluation is
introduced. Aliases/views may compose with the local pinned node.

Native compile preflight authenticates binding presence, expected key/scope/kind,
content, birth, owner/cut and complete target closure before Definition/task
admission. Compile trust is consumed at the existing pre-grant point, with only
the existing read-only Store borrow retained for native registry validation.
Construction commit rechecks the proof; historical reads check at the construction
committed cut, so later births cannot retroactively justify a prior Definition.

Only native semantic root-missing/target-mismatch failures can become ordinary
qualified builder rejection after successful observed exit. Corrupt proof chains,
I/O, owner, deadline and resource failures remain independently classified; the
worker-claimed rejection whitelist is unchanged. Rejection replay stays immutable.

Source declaration creates an existing exact alias to the authored ID, accepting
null or that identical caller target only. It never chooses another same-key
binding. Public graph inspection reports native metadata verification at its
stated cut, without physical data/version availability or selected materialization.
The first lane refuses partitioned target bindings rather than inventing translation.
