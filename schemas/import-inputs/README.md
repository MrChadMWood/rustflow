# Contract regeneration inputs

Run `python3 -B tools/import_contracts.py` from the checkout. Current regeneration
does not need `docs/baseline`, `PROJECT_SOURCE.json`, or qualification archives.

The three JSON contract seeds here are the original, unadapted inputs for
`schemas/records.schema.json`, `schemas/message-payload-contracts.json`, and
`schemas/record-domains.json`. The operational-profile fixture is used only to
bootstrap a missing `profiles/candidates/native-read.json`. Each is an exact byte
copy of its original sealed member. The importer pins those member hashes and
uses the existing byte-identical `schemas/value.schema.json`,
`schemas/worker-envelope.schema.json`, `schemas/operational-profile.schema.json`,
and `contracts/identity-vectors.json` in place. Restore those maintained inputs
from source control if missing; they are not generated files.

`contracts/provenance.json` retains the original `source` labels and digests as
historical lineage, not runtime paths. The full archive seal and its independent
validators are unchanged. Maintained schema components and recorded adaptation
documents continue to feed the current generator. If an installation was
interrupted, restore a matched output/provenance set before removing
`contracts/import-pending.json`; do not regenerate from a mixed set.
