> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Independent native checks candidate

`rflow check` evaluates existing native materializations without rerunning their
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
rflow check seal contract-input.json --profile PROFILE --candidate-profile --json
rflow check register contract-record.json --workspace WORKSPACE --intent command:r128:00000000000000000000000000000200 --profile PROFILE --candidate-profile --json
rflow check run check-input.json --workspace WORKSPACE --intent command:r128:00000000000000000000000000000201 --profile PROFILE --candidate-profile --json
rflow check inspect CHECK_ID --workspace WORKSPACE --profile PROFILE --candidate-profile --json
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

## Required typed fields on an exact output

Initialize a fresh candidate workspace with `rflow init --output-schema-checks`
in addition to the normal candidate/profile/workspace/intent options. This
development selection is off by default, cannot upgrade a workspace, and is
not composable with the other development init flags in this increment.
After an ordinary prepared task run, use `rflow asset capture` to register the
named output, then use the `check` commands above with its materialization ID.
For example:

```json
{
  "kind": "NATIVE_CHECK_CONTRACT_V3",
  "revision": "1",
  "subjects": ["orders"],
  "predicate": {
    "kind": "REQUIRED_TYPED_FIELDS",
    "subject": "orders",
    "fields": {"count": "int", "reviewed_at": "null"}
  }
}
```

The inline `json`/`1` Result must contain a typed map. It may contain extra
fields. Each named field must be present with the exact tag (`null`, `bool`,
`int`, `f64`, `text`, `bytes`, `list`, `map`). Keys match exactly, without name
normalization. Missing, explicit null, and mismatched types are distinct;
missing or wrong fields, including non-map values, yield retained `FAIL`. No
coercion or nested schema rules are applied. Unsupported Result codecs yield
`ERROR`. The declaration admits 1–32 fields with nonempty keys up to 128 UTF-8
bytes, inside the existing profile limits. V3 admits only this predicate.

For publication, activate a policy requiring the contract, prepare a candidate
with its exact materialization, and explicitly accept the candidate. Preparation
freshly evaluates the policy's exact bindings and retains its own evidence; a
separately run check cannot be supplied in place of that evidence. Changing a
contract revision selects a new contract ID. A failed preparation remains
inspectable and cannot replace the accepted head.

Complete response/page limits and precommit reply admission use the same
metadata-document and query-byte predicates in Rust and CLI paths. Cooperative
work/lifetime bounds and commit handoff are documented in
`native-assets-candidate.md`. Broader schema and SQL checks, freshness/completeness,
external physical validation, reuse and full LF-DX011 qualification remain in flight.
