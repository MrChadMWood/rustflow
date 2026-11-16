# Independent native checks candidate

`flow check` evaluates existing native materializations without rerunning their
producer, importing author code or accessing providers. Declaration, evaluation,
evidence retention and asset publication are distinct operations. Current local
predicates are full typed-Value equality, exact Value tag and two-subject equality.

Declare a contract in `contract-input.json`:

```json
{
  "kind": "NATIVE_CHECK_CONTRACT_V1",
  "revision": "1",
  "subjects": ["orders"],
  "predicate": {
    "kind": "VALUE_EQUALS",
    "subject": "orders",
    "expected": {"tag": "int", "decimal": "42"}
  }
}
```

```sh
flow check seal contract-input.json --profile PROFILE --candidate-profile --json
flow check register contract-record.json --workspace WORKSPACE --intent command:r128:00000000000000000000000000000200 --profile PROFILE --candidate-profile --json
flow check run check-input.json --workspace WORKSPACE --intent command:r128:00000000000000000000000000000201 --profile PROFILE --candidate-profile --json
flow check inspect CHECK_ID --workspace WORKSPACE --profile PROFILE --candidate-profile --json
```

Save the `seal` result's `data` record as `contract-record.json`. `check-input.json`
names that exact registered contract and the complete subject vector:

```json
{
  "contract_id": "contract:sha256:<64 lowercase hex digits>",
  "subjects": {
    "orders": "materialization:sha256:<64 lowercase hex digits>"
  }
}
```

A cross-subject contract declares sorted subjects, for example `left`, `right`,
and `{"kind":"SUBJECTS_EQUAL","left":"left","right":"right"}`. Changing
either subject, contract revision, native implementation or required evaluation
context invalidates an exact-PASS match. Typed null, numeric/text values and
missing subjects stay distinct. The writer rederives each materialization/Result
pair and the verdict from actual registered native provenance.

PASS and FAIL are retained; an unsupported codec such as managed-file content
records ERROR instead of pretending it was evaluated as a scalar. NOT_RUN cannot
satisfy a required check. A successful command means evaluation/inspection and
retention succeeded: inspect `data.record.payload.verdict` and the `checks`
outcome for the verdict. No check command publishes an asset.

Evidence records explicit FULL sampling, profile, read cut and captured evaluation
time. Same-intent retry returns the original evidence/clock/cut; changed subjects
under that intent collide. Inspection checks provenance without Python/provider
access. Another evaluator implementation is `UNSUPPORTED_CHECK_IMPLEMENTATION`,
not silently current PASS or corruption; retain the original matched reader.

The structural schema is `schemas/native-checks.schema.json`; native predicates,
identity and registered provenance supply its consequential meaning. The lf/2
required semantic manifest selects native-checks revision 3 and asset-records
revision 2. Record payload version 1, D03 identity and standalone lf/1 transport
remain separate. Older semantic stores are refused, not migrated or resealed.

The current native-checks successor is revision 3. A new contract kind
`NATIVE_CHECK_CONTRACT_V2` also supports
`{"kind":"INTEGER_SUM_AT_MOST","left":"left","right":"right","maximum":"1"}`.
It compares exact canonical typed integers, including the existing full digit
limit, without floating coercion. Null/text operands produce ERROR. Contract v1
continues to reject this opcode; existing v1 contract payloads/IDs are unchanged.

Complete response/page limits and precommit reply admission use the same
metadata-document and query-byte predicates in Rust and CLI paths. Cooperative
work/lifetime bounds and commit handoff are documented in
`native-assets-candidate.md`. SQL/schema, freshness/completeness, external physical
validation, acceptance, reuse and full LF-DX011 qualification remain in flight.
