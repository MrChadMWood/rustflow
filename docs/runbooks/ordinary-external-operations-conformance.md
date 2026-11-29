> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Ordinary external operations — RF-A10 conformance

Two different operations need no RustFlow integration implementation:

- A prepared Python task uses `urllib.request` for bearer-authenticated HTTP
  retrieval and produces public row-count data.
- A prepared Python task uses `sqlite3` for a read-only aggregate over an external
  application database and produces an integer total.

The [ordinary module](../../tests/fixtures/authoring/ordinary_external_operations.py)
contains normal `@task` functions. No provider declarations, handler catalogue,
operator provider resources, special controller or alternate executor is involved.
Prepare a normal entry importing the selected function, then use existing public
commands:

```sh
python -m flow_sdk.prepare --entry entry.py \
  --module operations tests/fixtures/authoring/ordinary_external_operations.py \
  --out project.rfpy
flow run project.rfpy --prepared-project --workspace WORKSPACE --profile PROFILE \
  --candidate-profile --interpreter PREPARED_PYTHON --trust-project --intent ID --json
```

For HTTP credential output, the entry supplies `secret_ref('credential','account-a')`
and the invocation explicitly adds `--secret-env credential account-a ENV_NAME` and
`--trusted-python-results`. Credentials remain private delivery inputs, not endpoint
text, source code, provenance or fingerprints. Restrictive mode is preserved and
does not permit useful nonnull credentialed results by default. No secret scanning
or integration privilege exemption is introduced.

## Concrete journeys and authority

HTTP503 is a genuine user-operation failure: the authenticated request occurs,
native execution commits FAILED with fixed private diagnostic suppression, and
no result is invented. Correcting the service to200 and using a fresh intent returns
the expected integer2. Replaying failure/success after deleting all preparation
sources, removing the credential and stopping the service returns original durable
data without another request; following ordinary work succeeds.

SQLite receives an actual UPDATE against `mode=ro`, causing a genuine failed task
without changing application-database bytes. Corrected SELECT sum(amount) produces42.
Deleting preparation sources and the application database still permits original
failure/success replay without recreating the database, then ordinary work proceeds.
The application database is separate from RustFlow's authoritative metadata store.

Native admission/inspection proves both implementations are ordinary Python in the
prepared operations module, with null driver authorization/provider observation.
The selected environment artifact matches ordinary worker bytes and differs from
the provider executor. Native process exit is observed, completion is committed,
resources are released and Results are written by the existing fenced authority.
Independent service authentication and application-file hash assertions complement
those native facts; native metadata is not physical proof of an immutable external
read. Both inputs are unversioned mutable location literals, not a declared
ExternalDataRef or qualified snapshot. Opaque tasks remain NONCACHEABLE and external
effects NOT_RECONCILED. Existing explicit native reference-strength meanings remain.

Denied credentials cause zero HTTP requests and zero task admissions, retaining
the existing pending SOURCE/SOURCE_RECOVERY_REQUIRED boundary. The witness does
not clear it or claim automatic recovery. Known terminal task failures support
deliberate fresh correction and original replay. Missing grants, restrictive policy,
known raw-leak/cleanup controls and diagnostic privacy remain applicable.

## Evidence boundary

For a separate journey from a pinned SQLite fixture to an exact native check
and accepted Result, see [checked local SQLite](checked-local-sql.md).

RF-A10 asks for distinct ordinary operations through unchanged generic code and a
provider-free pure model. These witnesses and the existing architecture guards
target precisely that criterion; no product code change is needed. Selected
verification includes public SOURCE, trusted/private results, prepared project and
installed/sealed SDK execution. Product input identity is checked against the
accepted native cut, rather than automatically rerunning unrelated Rust/feature
campaigns. No remote SQL/dbt profile, native-extension packaging, snapshot/recovery
engine, publication70 or whole-task/release qualification is implied.

Reviewed RF-A10 closure: [15-batch actual-dependency packet](../../qualification/progress/LF-T011/ordinary-external-operations-conformance-v1/receipt.json)
and [independent code/source/evidence review](../../qualification/reviews/LF-DX005/ordinary-external-operations-conformance-review.md).
The native product remains byte-identical to its accepted predecessor. Later
documentation records this bounded conformance result, not release qualification.
