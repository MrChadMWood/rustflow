> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native credentialed driver reporting — LF-DX005 integration candidate

This successor wires the earlier [model](credential-use-v1-candidate.md) and
[HTTP component](http-version-component-v1-candidate.md) through the existing
native scheduler, permission, fresh worker and fenced output-set transaction.
It does not qualify external providers, supported defaults or the full
LF-DX005/release exit. Explicit trusted ordinary-Python reporting follows the
separately adopted [result policy](trusted-python-results-candidate.md).

## Authoring and operator authority

`flow_sdk.http_version(secret_ref(...), endpoint=..., account_scope=...,
resource_scope=..., subject_id=...)` declares three required JSON ports: `data`,
`check`, `metrics`. The request fields are literal metadata; credential bytes
are not arguments. The helper emits explicit `provider_operation` implementation
metadata, with separately sealed semantic contract and implementation artifact
identities. Native runtime selects the provider executor; this is not a magic
ordinary Python callable. Ordinary SDK tasks use the separate Python executor.

The operator supplies both `--secret-env REFERENCE CAPABILITY_SCOPE ENV_NAME`
and `--resources operator-resources.json --allow-resource NAME`. Resource
descriptions name an explicit supported operation, configuration and credential
references; permission is granted independently by name. They cannot select an
arbitrary module or script. These are public reference/resource
grants, not private values. Source-command intent binds them before construction.
Native review derives driver authority from immutable construction/definition
records and these operator arguments, not the author's returned reporting policy.
Account/resource/subject/endpoint/reference substitutions refuse before lookup.

The installed SDK's thin `run` client accepts equivalent `secret_env` triples
and `resources`/`allow_resources`, forwarded as literal argv without a shell.
No Python scheduler or custom orchestrator wrapper is involved. The authoring
fixture `tests/fixtures/authoring/credentialed_http_version.py` describes the
service contract; a service must exist at the selected endpoint. The native tests
use independently owned ephemeral loopback services and endpoint substitutions.

## Permission, bytes and private delivery

The existing `TaskExecutionPermit` rechecks current owner, process, run/attempt/
segment/channel, immutable task, literal inputs, environment and resource scope.
Runtime compares current resource/credential grants before resolving secrets.
`authorize_driver` consumes that permit and creates a process-bound execution
lease. After EXECUTE_PERMISSION, a bounded private DRIVER_CODE frame carries the
compiled-in driver bytes, exact build and artifact digest. Current implementation
descriptor v2 binds the selected artifact and executor; historical v1 uses its
original environment dependency checks. See selected dependency closure below.

The fresh worker verifies code digest and binding before receiving the private
credential frame. It executes only that verified shipped artifact: captured author
source is verified as provenance but is not imported/evaluated in this mode.
The ordinary SDK and standard-library loader restrictions remain. No package
lookup/install, ambient driver import or new listener is introduced.

Private runtime types transition from resolved to delivered credentials only
after successful frame transmission. The same owned secret allocation supplies
the frame and the later native screening. There is no separate screening-byte
argument or public constructor for delivered state. Successful send is transport
completion, not a claim that the worker consumed the frame.

## Screening and writer independence

The model validates the whole fixed report before identity creation. The runtime
then screens declared string values for the raw credential and known hex,
SHA-256 and unpadded standard/URL-base64 representations. This happens before
envelope or Result hashing. SHA-256 here is a private fixed-byte screening value,
never an identity/provenance field. No expanded hex/base64 set or formatted digest
strings are retained. Matching uses fixed report fields and encoder cursors,
with no recursive scanner walk. Known buffers are best-effort cleared; physical
erasure and arbitrary transformed-secret detection are not promised.

Admission reserves 512 bytes of scanner workspace from `redaction_state_bytes`
before lookup, then charges actual retained credential allocation capacity before
delivery and during scanning. The prepared 1,024-byte candidate budget admits
512 credential bytes and refuses 513. Fixed workspace includes retained control/
digest/cursor state; private delivery serialization is separately IPC-budgeted.
This is not complete allocator, TLS, call-stack or aggregate RSS qualification.

Across crates, the runtime supplies one-shot trusted-controller testimony over
the exact proposal being sealed. The store validates structure before invoking
that callback, then validates/hashes the envelope. The private-field result is
named `ControllerAttestedDriverReport`: it is not a cryptographic guarantee
against deliberately malicious native controller code. The qualified controller
implementation is part of the trusted computing base. This avoids moving secret
I/O into the store, a dependency cycle, or a new authority registry.

The fenced writer independently rederives immutable driver/resource/reference/
output authority, requires that attestation for first acceptance, checks its
admission binding and independently observed quiescence, and commits every slot,
completion and reservation release in the existing transaction. Raw proposal
commit calls refuse before hashing. Proofless replay is allowed only for the
exact previously accepted proposal/process receipt. Reported CHECK metadata
does not set native check acceptance: receipts still say `checks:NOT_RUN`.

## Finite operation and failure semantics

The HTTP artifact limits decoded body bytes to 8,192, consumed HTTP framing to
32,768 bytes and reader calls to 16,384. Framing accounting excludes possible
buffered prefetch and TLS overhead; it is not a universal on-wire byte bound.
The existing supervised task deadline terminates slow-drip peers, rather than
relying only on the one-second per-I/O socket timeout. Owned witness handlers,
connections and worker processes have observed cleanup controls. HTTPS and real
provider behavior remain unqualified here.

Literal reflection produces a failed empty report; hostile known-derivative
reports reach native `CREDENTIAL_REPORT_REFUSED` with no Result/slot/completion.
Interrupted or rejected reports can leave a durable unresolved admission; that
is not reservation release or permission to retry. Lost accepted ACKs replay
without Python, credentials, source or duplicate HTTP I/O. WAL denial accepts no
prefix. No path grants publication authority, automatic external-effect recovery,
or general exactly-once semantics.

## Actual format transition

### Selected dependency closure (implementation descriptor v2)

The base Python environment contains interpreter, SDK, builder and ordinary task
dependencies. It does not include the optional provider executor or every shipped
driver. Provider selection becomes known after Python evaluation at native binding.
The selected task's existing `dependency_contract.code_ids` contains its sealed
implementation fingerprint: semantic contract ID, artifact digest, entrypoint,
executor ABI, and (for v2) exact executor digest. The semantic contract remains v1
when its meaning is unchanged. V1's original identity preimage and closed grammar
remain unchanged; v2 is explicit and has no missing/null/version fallback.

The store derives selected digests from immutable construction/operator authority,
not arbitrary worker fields. Native registry equality checks, actual executor-byte
agreement, delivered artifact hashing and process-bound report attestation remain
required. An environment duplicate was a consistency check, not independent code
approval. No credential bytes/fingerprints become identity inputs.

Required workspace semantics `provider-operation: 2` make this an explicit lf/2
semantic successor with unchanged physical SQL. Revision-1 and revision-2
workspaces require matched readers; there is no automatic reopening, migration or
rebind of old grants to new code. Retaining v1 record validation/permit derivation
does not promise fresh execution of old workspaces under the current runtime.
The accepted publication checkpoint `5d69cee` remains its matched historical cut.

Complete executable/build provenance is retained by the source/binary evidence and
selected descriptor. Unused-driver changes leave ordinary environment/task identity
stable; selected-driver/executor changes alter the selected implementation and
Definition identities. Opaque environments/tasks remain noncacheable. This is not
a new reuse capability or a claim of arbitrary Python dependency discovery.

The historical lf/1 integration SQL digest was
`56d398e7b46b666929b02b3235afe9f4d6720d370f684d317004c5563dabc537`.
Exact predecessor `894174c0…` is retained at
`tests/fixtures/store/pre-credential-driver-schema.sql`. SQL structure is unchanged;
context/report authority semantics deliberately changed the exact digest. The
current lf/2 successor separates catalogue layout, semantic manifest and raw DDL
provenance; see `contracts/storage-contracts-v1.json` and
[trusted ordinary Python results](trusted-python-results-candidate.md). Context
fields remain closed; consistently resealed unknown authority refuses readback.
The [transition matrix](candidate-store-transitions-v1.json)
now covers five actual matched historical readers. There is no migration,
compatibility view, destructive recreation or authority gained by restore.

Current development evidence includes native model/runtime tests, the unchanged
21-test restrictive secret suite, five HTTP component controls, and 18 native
driver workflow controls, including installed SDK, pre-resolution refusal,
delivery ordering, native derivative refusal, state-budget boundaries, slow-drip
termination, raw-writer refusal, WAL rollback, ACK replay and resealed context
corruption. Source-bound integration and independent review are recorded in the
live ledger; direct passing tests alone do not close the task.
