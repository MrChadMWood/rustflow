# Named return from an admitted executable origin (R32-M4-02)

This is a private SQLite named producer fixture through fenced acceptance,
not an enabled public execution route. The checked scalar origin and private unbound named
native graph are separate. Neither fixture runs a workspace-admitted named
body. See [result bundles](result-bundles.md) and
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
   input together. `submit_local_named_origin` checks the exact captured
   source, callable and portable requirement, reconstructs the graph’s
   revision and declarations without trusting the tuple's digests, and joins
   the requested active deployment. It writes both rows, their ordinary
   named contract and predecessor edge, and the same canonical named graph
   pin on both rows at `submit_local_named_dependency`'s transaction boundary.
   Exact pending replay and
   `verify_local_named_origin` compare both rows and pins in a single
   snapshot. An incomplete graph, a missing or changed pin, or an existing
   unbound graph refuses rather than being repaired. The caller supplies the
   exact source for validation; replay does not load source or CAS.
   Both marked rows are excluded from readiness and existing ordinary and
   unbound private claims. A surviving peer marker also refuses a claim when
   one row loses its marker. No separate setter or retrofit.
2. **Claim and worker.** `claim_local_named_origin` independently checks the
   builder tuple, then compares both retained rows, pins, named contract and
   exact edge at the existing attempt insert, in the same SQLite writer as
   the registered-worker, lease and first-epoch transition. Only the
   producer can claim before its successful receipt; neither ordinary nor unbound named claim can use this
   marker. `verify_local_named_origin_attempt` rechecks the original graph
   identity, still-pending consumer, and live producer fence in one snapshot.
   This check does not attest a running interpreter. Only the private
   fixture lends stages: `lend_local_named_origin_stages` checks the live
   fence and exact retained contract, allocates the existing sealed-extent
   stages, checks again before returning all writers, and refuses a second
   lend. The original files remain on the attempt.

   The private subprocess combines the existing admitted fixture and
   descriptor modes. The child rechecks source bytes, callable and actual
   CPython before source evaluation. It matches the captured named
   declaration to the full slot map, independently checks each existing
   descriptor handle/codec, and compares device/inode with the trusted
   parent's position binding (including equal-size substitutions). The
   import-free producer may return a literal map of the exact names to
   scalar expressions; it writes each through the existing JSON encoder.
   Its reply reports only staged prefix lengths, not accepted output.
   `complete_local_named_origin_staged` consumes the successful reply and the
   original full descriptor set once. The reply must name every exact slot
   and its length must match the shared file position left by the sequential
   JSON encoder. Each prefix is sealed and installed using the existing
   durable CAS path; the full verified named bundle then goes through the
   existing acceptance writer. Inside that transaction the named-origin
   authority rechecks the original producer fence, graph, pins and contract;
   the receipt, terminal state and outbox commit together. A rejected write
   can leave uncredited CAS bytes. This path does not reclaim them.

   `replay_local_named_origin` compares the retained origin and original
   accepted receipt against the handle's prepared bundle and does not open
   source, stages or CAS. It cannot publish an absent receipt or retry an
   unknown exchange. A producer with no confirmed reply must not relend or
   submit fabricated lengths; the native loss policy still applies.
3. **Consumer handoff.** `claim_local_named_origin_consumer` uses the existing
   native attempt writer and `LocalNamedInput::resolve` to join the exact
   retained pair, complete named contract/bundle and independently supplied
   original producer receipt. It resolves only the planned slot and persists
   the canonical link on the consumer attempt in the same transaction as the
   first claim. The link reuses the existing input provenance fields, with
   the consumer fence rather than a nonexistent terminal completion.
   Fresh SQLite development format 69 adds `attempt.named_input`: format 68
   only had an acceptance-row link and could not retain this observation at
   claim time without fabricating a consumer acceptance. Old format and
   altered schema are refused. No migration is supported.

   `read_local_named_origin_argument` checks the live fence, exact original
   link and receipt under one snapshot, reads only the selected reference
   through verified local CAS outside SQLite, then rechecks the snapshot
   before handing bytes to the trusted caller for decode. Unavailable bytes
   are not substituted or grounds for relaunch; the existing hold-on-loss
   fence governs the attempt. Producer replay still works after the dependent
   is claimed or held, without reopening source or CAS.

The coordinator owns `Graph` / worker protocol, `executable_origin`, the claim
and submission seams, and any persistence/format changes. Do not combine the
v1 scalar origin and named pins by simply removing their mutually exclusive
guards. This fixture does not enable consumer execution or acceptance,
public dispatch, historical reuse, asset publication, PostgreSQL or restore.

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

To run the builder-to-native submission and rollback checks against a fresh
private workspace (no Python process needed):

```sh
scratch=$(mktemp -d)
export RF_NAMED_ORIGIN_FIXTURE="$scratch/workspace"
cargo test --offline -p flow-store --lib native_port_registry_exports_admitted_named_builder_fixture
cargo test --offline -p flow-cli --bin flow-local \
  admitted_named_builder_binds_exact_invocations_before_contract_and_input -- --ignored
cargo test --offline -p flow-store --lib \
  named_origin_submission_and_first_claim_are_exact_and_atomic -- --ignored
```

The real workspace admission authenticates `up` and its captured declaration;
the built graph binds `up.right` to `down.payload`. The test checks identical
rebuild, different revision for a different valid slot, and refusal of
changed source/declaration, wrong owner/slot and out-of-batch edges. That exact
builder tuple submits, claims the producer and verifies the live fence from
a read-only reopen with a synthetic registered worker. No worker runs. The native fault test aborts
after both invocation inserts and before retaining the second pin, proving
neither row or pin survives. It also refuses forged digests, incorrect
deployment, unbound retrofit, missing or mismatched retained pins, and claims
that lack named-origin authority. An injected producer state-update failure
rolls back the attempt insert, two SQLite writers yield exactly one first
claim, and altered attempt identity, expired lease or changed retained pins
fail live re-verification. The scalar origin builder still refuses this graph.

The subprocess fixture uses the same exported workspace and
`RF_PORT_ORIGIN_PYTHON` / `RF_PORT_ORIGIN_WRONG_PYTHON` (isolated CPython
3.13 and 3.11 with this checkout's SDK). Run
`cargo test --offline -p flow-cli --bin flow-local admitted_named_origin_child_accepts_and_resolves_exact_planned_slot -- --ignored`.
It sees `false` and `20` in separate extents, accepts both under the original
fence, claims the exact `right → payload` handoff and decodes `20` from
verified bytes. The producer replays from reopened SQLite with captured
source and CAS files unavailable. No consumer body runs. Changed
source, callable, wrong actual interpreter, changed codec/slot, missing or
substituted descriptor, and the ordinary worker are refused with no task
reply and untouched original extents. The native test refuses lending on
stale fences and changed retained identity. Native acceptance controls also
refuse a false length, incomplete or duplicate reply, expired fence, damaged
peer pin and unbound acceptance; transaction abort retains neither receipt,
outbox nor terminal progress, even with independently readable CAS bytes.

Native controls additionally refuse a wrong sibling, attempt, reference,
graph, damaged admission link or unavailable object, no predecessor
receipt, and ordinary/unbound or repeated consumer claims. An injected
link-write abort rolls back its attempt and leaves the producer receipt
intact. Consumer stale/expiry recovery gives no repeat permission.

## Independent consumer origin: upstream boundary

The existing workspace path cannot supply the second admitted executable
selection for this exact private graph. The probe uses the same captured
`up()` / `down(payload)` source as the native named builder. It registers
`down.payload ← up.right` in the same workspace Definition and registers a
separate managed output for `down` so the current asset-only reader has a
valid selector. That fixture-only output does not change the native graph
or imply asset publication.

`cargo test --offline -p flow-store --lib native_port_registry_refuses_independent_consumer_without_workspace_right`
exercises the real gates:

- The workspace authenticates the `up` admission and exact CPython 3.13
  source/callable. Identical source is not authority for `down`; the producer
  admission and consumer binding conflict, and changed bytes also refuse.
  The registered interpreter declaration refuses a CPython 3.14 selection.
- `review_construction_task` requires `down.payload` to refer to the exact
  committed **workspace Result** for the declared `up.right`. Omitting the
  input returns `UNRESOLVED_TASK_DEPENDENCIES`; a well-formed uncommitted
  selector returns `INPUT_RESULT_NOT_COMMITTED`. The native SQLite named
  receipt is not a workspace Result.
- The workspace completion validator returns `UNSUPPORTED_TASK_COMPLETION`
  for the exact managed slots from the plain `rustflow_captured.up`.
  It admits no output slots for an undecorated callable (`uses_sdk` requires
  `.__wrapped__` for Python). The probe uses the existing synthetic process
  fixture for that refusal; it does not run either body, commit a fabricated
  value, or release the unresolved producer's workspace reservation.
  `read_admitted_port_origin` finds no `down` admission at the cut, even
  with the registered binding. Changing to a decorated definition would
  change the source/callable contract, not solve this graph's join.

`Store::read_constructed_named_consumer` reads the committed construction at
the supplied workspace cut, authenticates its retained inputs, and compares
the named output, single direct input and Definition edge. It derives the
consumer's captured source digest, callable selector and portable CPython
requirement from the construction, with no input Result, consumer asset alias,
or admission. The registry fixture selects `down` before registering the
consumer alias and still exercises the existing admission refusals above.
The selection checks the retained declaration; an executing worker would
still have to validate the actual callable and interpreter. This read does
not grant readiness, repeat permission, or execution authority.

The builder/native owner can then bind both checked selections and the
exact `up.right → down.payload` declaration to the same graph before final
native owners, invocation and edge digests are derived. Do not hash final
contracts or a completed native receipt into the graph revision. Receipt and
selected argument remain the separate per-attempt checks. Follow-on worker
work must verify the **consumer's** retained source/callable and actual
interpreter before evaluation. Until then the supported exit remains
verified decoded input only; no consumer launch or acceptance.
