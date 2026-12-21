# Native acceptance and task success

**Current decision, adopted r3.2.** See the adopted scope (`docs/architecture/initial-release.md`)
and the r3.2 protocols (`docs/architecture/r3.2/PROTOCOLS.md`).

Function return means execution success unless a different completion
contract is declared. `False`/`None` are results. An exception fails the
attempt. Routine result acceptance commits automatically through the native
boundary; users do not create low-level proof records or explicitly publish every
task. An explicitly declared Boolean check may interpret its Boolean as a verdict.

Keep accepted execution, requested/empty coverage, actual materialization,
logical data version, physical storage version, check verdict and confirmed
consumption distinguishable. Checks bind exact versions. A nonblocking failed
check can coexist with a successful task, and optional-output success cannot
fabricate a required data input.

Completion accepts one immutable bundle under the current task claim and relevant
resource generation. Managed promotion uses the declared expected-parent policy.
Buffered semantic yields do not become accepted before the completion boundary.
Atomic native metadata is not a transaction across arbitrary external tables.
