# Portable cohort seal contract — isolated V3 Model unit

This is closed **portable syntax and consistency**, not native cohort authority.
Store rejects format2 Definitions and format2 seals, even with a format1 or
undeclared workflow. No capability, defaults, role IDs, activation, cohort writer,
inventory proof, recovery, SDK/YAML support or generation execution is enabled.
The preceding frozen candidate and Model V2 documents are not rewritten.

## Versioned payload

`WorkflowExpansionContract::parse` and `WorkflowExpansionRecord::{new,parse}`
accept format1 unchanged and explicit integer2. Standalone record schema_version
remains1. No other version, bool/null/string/float discriminator is accepted.
V1 fields/kind/policy literals, empty-template behavior, bytes and errors remain
unchanged. V2 requires these exact additions/changes to the V1 closed payload:

```text
format_version:2
kind:"WORKFLOW_KEYED_EXPANSION_COHORT:2"
graph_policy:"CONSERVATIVE_CUMULATIVE_ORIGINAL_CANDIDATE_FAMILIES:2"
generation:{plan_digest,index,prior_seals:[SealRef,...]}
aggregate:{candidate_count,row_bytes}
SealRef:{index,seal_id,seal_intent,binding_sequence}
```

All other policy literals and closed workflow/construction/template/graph fields
are the existing V1 meanings. V2 templates is nonempty, canonically ordered by
path with unchanged command/discovery identity/receipt/count rules. Zero-row
families are valid. V1 still permits an empty template array.

plan_digest is a native canonical blob digest. seal_id is an expansion content
ID and seal_intent a command event ID. New integer fields are canonical unsigned
u64 **strings**, additionally bounded by Limits.integer_digits; index0 is valid,
binding_sequence must be positive. Document bytes/nodes/depth/digits are admitted
before retaining a candidate. prior_seals has exactly index entries, with exact
ordered indices0..index-1 and distinct seal IDs/intents. Iteration/allocation uses
the actual bounded array, never the numeric index. Record parsing also rejects
a reference to its own record ID after exact content identity validation.

Cumulative candidate_count must be at least the checked sum of CURRENT template
counts (each template occurrence counts even for shared discoveries). The graph
must accommodate that cumulative count plus at least the current authored member
count. Existing current-count/graph consistency still applies. Arithmetic overflow
refuses. No prior counts, actual row bytes or historical graph are inferred from
references. row_bytes is a parsed claim, not a validation credit or quota grant.

## Typed API

`WorkflowExpansionVersion::{CompleteBatchV1,CohortV2}` is returned by `version()`
on contracts and records. `generation()` and `aggregate()` on a contract return
optional immutable checked metadata, absent for V1:

- `CohortGeneration::{plan_digest,index,prior_seals}`
- `PriorSealReference::{index,seal_id,seal_intent,binding_sequence}`
- `ExpansionAggregate::{candidate_count,row_bytes}`

Fields are private, with no unchecked constructor, public serde deserialization,
mutable payload access, trust flag or native proof constructor. Parsing a bad
last reference returns no public partial candidate and does not mutate input.
Payload/contract-ID access and exact record identity remain as before.

These getters authenticate neither the actual intended plan nor complete cohort
membership, prior seal facts/projections, birth/cut/owner/profile/deadline, complete
discovery/candidates or cumulative inventory. Future Store must rederive all of
those. Counts/bytes are per template occurrence without shared-FILE alias credit;
actual cumulative map_keys, canonical key+row bytes against map_total_bytes AND
staging_bytes, original Definition/full-prefix graph and authenticated allocation
subset remain native obligations. No work-meter framework, refund or quota growth.

## Schema and native deny boundary

The owned importer adds an explicit `cohort_contracts=False` recipe, preserving
the exact old default and the intermediate keyed-only generation recipe. The
current full pipeline opts in. Actual predecessor schema had only the standalone
lf/1 expansion payload; workspace V1 was validated by the custom Rust parser.
The new recipe consciously supplies closed workspace V1 and V2 payload alternatives
alongside that unchanged standalone payload. It does not rewrite standalone lf/1,
the45 domains, seven join enums, declaration grammar, discovery or collection data.
JSON Schema describes closed shapes; native domain/equality/order/u64/positivity
checks remain the Rust parser's responsibility.

Native `expansion_publication::seal_record` authenticates bytes/content identity,
fully parses the Model record, then denies CohortV2 with
`UNSUPPORTED_STORE_CONTRACT` before returning it to singular binding, cold/fresh,
family/child or recovery readers. The existing native publication factory also
denies a parsed CohortV2 candidate before replay/record/fact/projection publication.
These are unconditional deny guards, not capability-dependent enablement.
Definition's previous format2 hard fence remains unchanged. Existing V1 singular
other_seal/slot/birth/owner/history checks remain intact. Generic registered-context
and asset-record APIs do not allow the expansion domain; no allowlist is widened.

The native factory still prepares format1 only; its prepared fields are private.
Portable Model candidates cannot be injected as prepared native cohorts through a
new public constructor. Coherent old-history V2 record substitution must hit the
deny guard even when its Definition and workspace capabilities are all valid V1.
Native cohort publication/role/activation/recovery implementation remains a later
coherent unit after independent Model gates, not a claim supplied by this wire.
