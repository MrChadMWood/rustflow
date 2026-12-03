# Named return from an admitted executable origin (R32-M4-02)

This is a private builder and a proposed SQLite composition, not an enabled
named execution route. The checked scalar origin and the private named
native graph are separate. The builder now joins an admitted origin to a
named graph before submission; neither fixture runs a workspace-admitted
named body. See [result bundles](result-bundles.md) and
[exact asset-port planning](scopes/core.md#exact-asset-port-planning-finite-native-slice).

## Which identities join

| Fact | Existing source of truth | Not interchangeable with |
| --- | --- | --- |
| Admitted executable | `RegisteredPortOrigin` authenticates the workspace admission, workspace Definition/task, captured source, callable and environment. `ExecutableOriginPin` binds the checked executable entry and exact native `Invocation` to that origin. | A same-named task, a caller-supplied digest or a compatible interpreter alone. |
| Native named output | `NamedReturnContract` has a native `TaskOwner` and exact slot/codec declarations. `named_return_evidence::matches_invocation` joins owner path, `definition:<Invocation.definition>` and the contract digest in `Invocation.output_contract`. | The **workspace** Definition ID; `origin.port()` is an `AssetOutput`, not a `NamedOutput`. Even identical owner and name do not make them equivalent. |
| Planned consumer edge | `LocalNamedInput` identifies the exact same-run/revision producer `InvocationId`, its `TaskPort::named_output`, and the keyword argument. Its digest binds the consumer’s `Invocation.inputs`; the native required-success edge identifies the predecessor. | A historical receipt search, an asset slice, the reserved `result`, or another slot on the same producer. |
| Accepted named input | `LocalNamedInput::resolve` authenticates the producer’s original `Receipt` and complete canonical `NamedReturnBundle` from the admission snapshot, comparing invocation, epoch, commit/attempt and outcome. It then uses `NamedReturnContract::resolve_port` to return the slot’s codec and full reference. | An in-memory return, equivalent bytes from a different attempt, or a materialization. Decode only the verified bytes before body invocation. |

An asset binding such as `up.other` cannot authorize a named return with the
same spelling. Require an independent exact named declaration (slot and codec)
in the checked executable entry; the retained origin relates the **owners and
invocation**, not the port kinds. Named return acceptance supplies no
`MaterializationPin`, asset scope, or check evidence. The producer’s origin
does not attest the consumer’s source or environment.

A planned named dependency needs no historical cut: before its exact
predecessor accepts, the consumer remains unclaimed. An outside-submission
producer is not eligible for this path. In the asset planner,
`plan_new_submission` can select only an in-batch exact asset port/slice;
`plan` instead needs a backend-authenticated `PortCut` and a materialization
lookup at that cut. A missing cut or receipt cannot become an empty selection
or a read of latest. The workspace admission’s registry sequence authenticates
declarations, not native acceptance visibility. Historical **named** reuse
would require independently authorized exact receipt and visibility evidence;
there is no such lookup in the planned named route. Do not feed a named receipt
to the asset planner or invent an acceptance cut for it.

## Minimum integration for coordinator ownership

1. **Builder and submission.** `port_origin::build_named_origin` checks one
   admitted no-input producer with two required JSON-v1 slots and one
   in-graph consumer with one named argument and a scalar return contract.
   The fixture places a bounded literal declaration on the first captured
   source line (`# rustflow-private-named-v1: …`), independent of the
   registered asset output. This test-only adapter compares the checked
   source declaration to the requested one without importing the module; it
   is not a Python/YAML authoring interface or proof of the body’s return.
   The domain-separated named revision hashes the workspace and admission
   digest, existing canonical plan digest, sorted slot/codec declarations and
   exact producer/slot/consumer/argument selector, **before** deriving
   `TaskOwner`, `NamedReturnContract` or `LocalNamedInput`. Hashing the
   finalized values to derive that revision would be circular. A different
   valid slot is a different graph, not a substitution for an existing edge.
   `NamedOriginGraph::submission()` returns the registered origin, checked
   source, producer invocation and contract, and consumer invocation and
   input together. The later native owner must retain and recheck that
   association atomically at `submit_local_named_dependency`'s transaction
   boundary; no retrofit or separate pin setter. Keep private unbound named
   and origin scalar routes distinct.
2. **Claim and worker.** At the existing named producer claim / attempt insert,
   require the complete retained origin and named contract together, and the
   exact allowed dependent (at most the existing one-input consumer shape).
   An origin-bound producer cannot use the unbound named claim. Reuse the
   attempt-owned output stages; the current admitted Python request is
   scalar/no-input and cannot service this contract. A bounded private named
   request must recheck exact source bytes, callable and actual interpreter
   before evaluation and match all required descriptors to the declaration.
   Publication goes through `complete_local_named_staged` with its same
   fenced authority, also checking the retained origin. Neither a digest-only
   completion nor a successful scalar reply is substitute authority.
3. **Consumer and replay.** At `LocalNamedInput::resolve` use the same native
   claim snapshot to join the producer’s retained origin/contract to the
   planned edge and accepted receipt; don't resolve in a separate read before
   claiming. Reuse the existing reference verification, decode and canonical
   `named_input` link. Exact completion/reopen checks the immutable pins and
   link without reopening source, staging, or CAS; a new claim needing the
   argument still needs its verified bytes. Unknown replies do not authorize
   a new attempt.

The coordinator owns `Graph` / worker protocol, `executable_origin`, the claim
and submission seams, and any persistence/format changes. Do not combine the
v1 scalar origin and named pins by simply removing their mutually exclusive
guards. This proposal does not enable public dispatch, origin-bound named
acceptance, historical reuse, asset publication, PostgreSQL or restore.

## Test boundary

Run `cargo test --offline -p flow-store --test origin_named_contract`. With
the existing private native commands, the fixture writes two attempt-owned
JSON values (`false` and `null`), resolves `right` as `consumer.payload`,
retains a scalar `42` plus the exact named-input link and verifies replay
without CAS. It refuses reserved/asset/wrong sibling ports, partial or wrong
output contracts, a receipt with a mismatched attempt, a different revision,
and out-of-batch asset evidence without an authenticated cut. The Rust fixture
supplies the staged bytes and consumer result; it proves neither Python
execution nor admission of the proposed named shape.

To run the admitted builder fixture against a fresh private workspace (no
Python process or native named submission needed):

```sh
scratch=$(mktemp -d)
export RF_NAMED_ORIGIN_FIXTURE="$scratch/workspace"
cargo test --offline -p flow-store --lib native_port_registry_exports_admitted_named_builder_fixture
cargo test --offline -p flow-cli --bin flow-local \
  admitted_named_builder_binds_exact_invocations_before_contract_and_input -- --ignored
```

The real workspace admission authenticates `up` and its captured declaration;
the built graph binds `up.right` to `down.payload`. The test checks identical
rebuild, different revision for a different valid slot, and refusal of
changed source/declaration, wrong owner/slot and out-of-batch edges. The
scalar origin builder still refuses this graph.

At coordinator integration, execute the actually admitted producer and the
normal staged consumer decoder, then check the terminal evidence. In that exact journey
also refuse missing/mismatched origin, mutated source/callable/interpreter,
ordinary or unbound-private claim, wrong slot or incomplete staged output,
and stale attempt before receipt publication. Inject rollback between receipt
and terminal state to prove neither it nor the outbox survives. Confirm
metadata-only reopen/replay with source and CAS unavailable. Test historical
cut refusal separately from the cut-free planned path; do not claim a positive
historical reader or installed/public qualification from these tests.
