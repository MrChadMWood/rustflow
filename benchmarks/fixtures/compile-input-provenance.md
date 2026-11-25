# Maintained `xtask` compile inputs

The qualification record schema in `schemas/qualification-record.schema.json`
and registry in `contracts/qualification-requirements-v1.json` are the exact
bytes from the sealed TRS validation set (`qualification-record_FINAL.schema.json`
and `requirements_FINAL.json`, respectively). Keeping byte identity preserves
the schema and registry digests bound by existing observations. This does not
change the status or applicability of any requirement.

The historical performance operator decisions, amendment register and benchmark
catalog are used in the checker only by SHA-256 identifier. Those identifiers
are fixed in `xtask/src/performance.rs`; the checker independently enforces the
seven direction rows, PB IDs, and the 100-task/80%-reuse/3× comparison. The full
PB catalog and the historical decision documents are not checker inputs.

The LF-T044 handoff, mapping and distribution reference projections in this
directory retain the values used by the native manifest and its independent
Python preparers. They exclude host timing, inode identities and other non-input
run metadata. Original observations (SHA-256, for provenance only):

| Input | Original observation digest |
| --- | --- |
| `handoff-reference-pair-v1.json` | `15e3bbd5a3e9259973bea87e0d8a4b5545bb60a06fe999c2e0cdebfc78daaa6e` |
| `mapping-reference-cases-v1.json` | `dd5276082456bff981d41af744ed3cae79022fabdb250302a874ac3ae931b116` |
| `distribution-reference-cases-v1.json` | `d12c14e320377c60aea455ef3b2de4a83edb6bb755aec74004e00e39b069641c` |

The compile-bound successors are PB-22 v8, planning v6, coordinator v6, handoff
v5, mapping v4, both distribution variants v3, and analysis v9. The prior versions
are immutable; none of the methods, expected digests, measurement boundaries or
qualification flags changed. A prospective protocol must bind the successors
explicitly; this source change does not update or approve any registration.
