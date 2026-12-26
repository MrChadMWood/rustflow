> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Frontend identity conformance — provisional LF-T013 corpus

This corpus is a development contribution, **not Q07/Q11 qualification or a
public format freeze**. D03/D04 in `docs/baseline/TDD_FINAL.md` remain authoritative.

## What is compared

`tools/tests/test_identity_cli.py` extends the existing primitive vectors with
`tests/fixtures/yaml/identity-conformance-v1.json`. Its canonical strings are
written directly from the typed records; their preimage hashes were independently
calculated with OpenSSL. The frozen Python `validation/reference_codec.py` and
native `value` command must both match those exact bytes and hashes. Native YAML
parsing feeds the same independent encoder. Bytes have no implicit YAML scalar
spelling; that lane is explicitly absent for the bytes vector. Existing null,
signed-zero, malformed/nonfinite, NFC-collision and unknown-major controls remain.
Additional controls distinguish typed large integers from forbidden structural
numbers and check the selected profile's exact integer-digit boundary.

`tools/tests/test_frontend_identity.py` exercises:

* Installed SDK Python and native-parsed YAML proposals with **the same explicitly
  supplied source/environment/policy/resource context**. Native normalization sorts
  task/edge/output declarations. Full normalized records, canonical bytes and
  DefinitionIDs must agree; no identity-bearing fields are deleted.
* Complete typed Definition records with changed input, effect, callable,
  environment, output optionality or required check. Independent seals must pass
  the native standalone typed reader and differ. Passive read success does not
  activate optional outputs or authorize custom checks.
* Exact native SDK bundle schema/protocol major 1, module inventory, per-module
  bytes/digests, aggregate fingerprint and `RFSKD001` container digest against an
  independently assembled installed-source package.
* Real prepared sources, native SOURCE API execution and retained construction reads;
  Python/YAML × declarative/Python blueprint forms share ordinary native tasks.
  Whole Plan hashes are checked against the independent encoder, and source-free
  native inspection must preserve the exact result. Captured locks, observations
  and validator IDs are retained, not projected away.

The small `flow-runtime` example `frontend_identity` delegates normalization and
construction inspection to existing native APIs. Its run mode executes SOURCE and
reads its construction within the same existing Store owner; it is not a public passive
inspection API or a second writer implementation. Positive assertions use native
records, not direct SQL reads.

## Identity versus provenance

| Identity | Comparison rule |
|---|---|
| SourceSnapshot | Original bytes/language/capture policy; changed source bytes may legitimately change the ID. |
| Definition | Hash the entire admitted payload. D03 excludes comments/formatting/spans; D04 also requires Python implementation source identity and component locks. Do not delete those required fields to manufacture equality. |
| Plan | Hash the entire payload, including Definition, environment, selection/request, workspace/baseline, profile and expiry policy. Cross-run request/owner differences are not a plan-equivalence control. |
| Result | Typed value plus codec/schema contract; producer provenance is separate. A bare Value in the `result` domain tests only the hash primitive. |
| Blueprint lock/check | Exact captured implementation and validation subject matter. Behaviorally equivalent graphs alone do not establish whole-lock/check equality. |

The captured YAML formatting/order test retains both complete native records
before asserting VT-YAM-008's promised semantic equality. A failure identifies an
unmet semantic/source separation boundary, not permission to weaken native source
binding or invent a replacement semantic ID. Fixed-context proposal parity is a
different, explicitly narrower positive control. Source-map identity is not used
as a semantic equality oracle.

## Running and interpreting the corpus

Prebuild `flow-cli --bin rflow` and `flow-runtime --example frontend_identity` with
the prepared locked/offline toolchain. Set `CARGO_TARGET_DIR` to that private build,
`PYTHONPATH=python:tools/tests`, and `FRONTEND_IDENTITY_FIXTURES` to a fresh owned
short path (native Unix socket paths are finite). Run:

```sh
python -B -m unittest -v test_identity_cli test_frontend_identity
```

The existing `test_frontend_corpus` supplies published unsupported vocabulary,
ambiguous-scalar, schema and lexical controls; `test_blueprints` and its transaction
and reference-admission suites supply export/membership/foreign-reference gates.
Do not duplicate those passes as new coverage or silently filter their failures.
The existing joined Plan parity and generation-proposal parity suites remain
behavioral/proposal evidence, not full identity qualification.

Keep raw failing vectors and source-bound commands. Named/optional outputs,
control groups, branch/keyed families, rename-history/reuse continuity, Q11's
alternative candidate scheme, physical preallocation/memory bounds and all
remaining task/profile/release obligations retain their existing holds. This
corpus grants no new capability or normalization policy.
