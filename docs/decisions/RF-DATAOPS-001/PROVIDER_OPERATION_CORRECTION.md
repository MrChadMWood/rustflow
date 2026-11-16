# Provider operation correction — explicit implementation and closed catalogue

Authority: operator corrective directive §§3–4,6–9, 2026-10-19. Affects RF-DA-17/
18, LF-DX005/007/017/019/020/026, LF-T011/013/022/035/036, D01/D03–D06/D12/D15.
Status: direction approved by that directive; implementation and qualification
must be recorded independently. This is an additive D04.1 implementation-union
amendment, not a change to frozen baseline files or old identity preimages.

## Decision and alternatives

Keep ordinary `python` and `command` implementations. Add an explicit versioned
`provider_operation` variant, lowered to the same native execution/output units.
It pins provider/operation contract and implementation identities and environment;
it is not an importable captured-Python qualname. Native runtime binds friendly
selectors to an exact closed shipped catalogue before normalization. Unknown,
unqualified or unsupported contracts/capabilities fail visibly.

Option A (HTTP names in every layer) is rejected: 12 production files and an
ordinary-task IPC regression demonstrate the maintenance/cost failure. Option C
(only existing Python/command) supplies correct execution mechanics but no honest
registered-operation descriptor or constrained reporting identity. Choose small
Option B over C's existing worker/writer mechanics, without a new runtime/crate,
callback loader, marketplace or scheduling authority.

The pure model validates descriptor structure, semantic contract identity,
artifact/implementation identity references, exact requests/grants and report
constraints. It contains no Python script, physical URI parser, source-file
self-hash or provider-name dispatch. Runtime owns artifact bytes, implementation
selection, physical configuration validation and transport. The writer rederives
authority from immutable native-approved catalogue/resource metadata in the
construction scope, never a worker-provided catalogue.

Semantic contract ID hashes explicit version/capability/input/report/effect
meaning. Artifact digest hashes actual artifact bytes. Implementation identity
binds semantic contract, artifact and executor ABI. Environment records relevant
loaded closure; authorization binds actual execution/resource scope. Source-text
comments may change artifact provenance, not an unchanged semantic contract.
Registration/qualification remains distinct from describing capabilities.

Resource descriptions move to operator-owned versioned logical references;
explicit grants are a separate act. Author declarations select the resource and
operation rather than repeating endpoints/private authority. The current inline
HTTP syntax is unshipped candidate history, not a permanent privileged family.
The HTTP implementation and its real negative controls are retained as an adapter.

## Required activation and extension controls

- Exact typed implementation/schema/native validation and deterministic importer
  adaptation; reject the former magic Python module as a provider declaration.
- Python and passive YAML candidate lowering resolve through identical native
  catalogue/contract semantics; no provider-owned planner or Python policy.
- A structurally different local conformance operation follows the same dispatch,
  resource, report and writer path with registry/artifact additions only.
- Separate compact provider executor from ordinary task executor; original partial
  framing/EOF/deadline controls must reach authorized import without larger limits.
- Source/artifact swap, stale contract/build, grant substitution, unknown fields,
  attempt/channel substitution and wrong screening material refuse at the actual
  enforcement boundary. Native controller trust is explicit, not cryptographic.
- Provider reports are labelled observations/claims with source/cut/version
  provenance and weak-reference/availability strength. PASS cannot manufacture
  required native evidence or alter acceptance/publication.
- Only observation/bounded invocation capabilities implemented here may dispatch.
  Submission/handles/reconcile/cancel/publish require the independent durable
  protocols and qualifications in D12/D24/E08; a local timeout is not remote stop.

No product/provider/platform/release qualification is established by this decision.
Any persistent contract expansion must also follow the storage successor plan,
retaining original candidate readers/data and refusing unsupported semantics.
