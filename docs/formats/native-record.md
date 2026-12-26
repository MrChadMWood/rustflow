> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native record and identity development interface

Status: LF-T003 implementation candidate. Public format freeze remains LF-T013;
this is not a released compatibility promise or a workflow runtime.

## Executed commands

```sh
CARGO_HOME="$PWD/.cargo-home" cargo build --locked --offline -p flow-cli
target/debug/rflow help
target/debug/rflow version
target/debug/rflow inspect RECORD --profile profiles/candidates/native-read.json --candidate-profile
```

`identity`, `value` and `identifiers` are native conformance tools using the same
explicit profile arguments. `identity` accepts `{ "domain": "result", "payload":
{ "tag": "null" } }`; `value` accepts a tagged Value directly; `identifiers`
accepts an array of identifier segments. They return JSON with canonical bytes
as hex and the domain-separated ID, or normalized identifiers. Hashing a bare
Value in the `result` domain reproduces the reference primitive vectors; it is
not a complete ResultRecord or a usable result reference.

## Standalone passive transport

The five-byte ASCII prefix `lf/1\n` is followed by one bounded UTF-8 JSON record
envelope: `schema_version`, `record_type`, `record_id`, `payload`. The inspector
checks the prefix before reading any body bytes. This is the standalone record
transport selected for the implementation slice, not an LFAR archive. LFAR/1's
existing framing remains separately specified for LF-T032. No transport byte
enters the record's identity. JSON whitespace/property order may vary; duplicate
keys, lone surrogates, structural floats, trailing JSON and oversize/deep input
reject. Unsupported prefix/body major returns `UNSUPPORTED_FORMAT`.

Currently only `definition` envelopes are inspectable. The embedded schema
validates all nested control shapes, including unknown fields and typed values.
NFC-colliding task paths reject. Graph/reference/cycle checks and executable
definition authorization belong to the authoring/core slices. A displayed
definition is passive retained data, not permission to execute it. No Python,
workspace store, custom codec or project import is used by these commands.

## Exact identity

JCS-compatible structural JSON uses UTF-16 code-unit property order and unmodified
data strings. Structural JSON integers are restricted to the exact IEEE-754
integer range; domain integers and finite f64 values use the typed decimal/bits
forms. D03 preimage is unchanged:

```text
UTF8("localflow\0") || u16be(1) || u16be(domain length) || ASCII(domain)
                    || u64be(canonical payload length) || canonical payload
```

SHA-256 is rendered as `domain:sha256:<64 lowercase hex>`. `record_id` is outside
the hashed payload. Blob hashing remains a different raw-byte operation.
Checksums establish integrity against an expected value, not authenticity.
Typed null, optional absence, int/f64, positive/negative zero, bytes/text and
empty values remain distinct. Identifiers normalize to NFC before uniqueness;
arbitrary data-map keys/text do not normalize. Normalization uses the inspected
unicode-normalization crate's Unicode 17.0.0 data.

## Candidate bounds and limitations

Every data command requires a complete 70-limit materialized profile and explicit
`--candidate-profile`. The included profile is an internal fixture, with no
approved defaults or platform-support claim. It binds its own content identity
(the profile object excluding `profile_id`) and permits only passive read tests.
This slice requires equal metadata/inline byte ceilings and source/value depths;
other combinations reject as unsupported rather than relaxing either limit.
Memory/process hard enforcement remains explicitly NOT_RUN. Header profile
parsing itself has fixed 64 KiB/16-depth/2048-node admission ceilings. Native
record parsing supports depth at most 64, rejects zero bounds, and enforces
encoded bytes, parsed nodes, canonical output size and integer digit limits.

Without `--json`, errors print stable codes to stderr: invalid input 2,
unsupported 3, resource exhaustion 8, I/O 10. With `--json`, the implemented
[versioned command envelope](command-result.md) preserves operation/domain
outcome separation. The standalone transport and profile policy are implementation details
to review with frontend parity before public freeze.

Imported identity vectors retain byte parity. Native initialization can create an
empty genesis candidate before a workflow or interpreter exists. In that case only,
`base_acceptance_event`, `definition_id` and `environment_id` are null, and
`result_set` and `check_ids` are empty. Ordinary candidates have a nonnull base and
require valid definition and environment IDs. The same fields remain required;
unknown fields still reject. This schema rule does not grant authority to create
genesis during ordinary publication or restore.
