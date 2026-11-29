> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Portable schema local-reference candidate 2

The product reports `PORTABLE_SCHEMA_2020_12_CANDIDATE_2`. This is an explicit
working candidate revision, not LF-T013 format freeze, target approval or complete
JSON Schema support. Vocabulary/assertion/default/custom-validator rules remain
the strict subset documented by final TRS §11.3/TDD D04.3. The isolated candidate-1
source, profile and receipts remain unchanged and retain their old exclusions.

## Reference interpretation

The offline path accepts root `#` and pointers rooted under local `$defs`.
No external URI, `$id`/anchor registry, remote/file resolver or callback exists.
Locality is checked before decoding. JSON Schema Core §5 selects JSON Pointer versus
plain-name fragment syntax first: an empty fragment is root; a pointer starts with
literal `/`. Named fragments and an encoded leading slash remain unsupported,
not silently promoted into pointers.

Within pointer syntax, percent-encoded octets are decoded **once** as strict UTF-8,
then each RFC6901 token's `~0`/`~1` escapes are decoded once in order. Malformed hex,
truncated escapes, invalid UTF-8 or invalid tilde escapes refuse. Object keys match
exact code points, including empty/NUL/Unicode keys; no NFC normalization is applied
to data. A decoded key that happens to contain a file/HTTP URI is still a dictionary
key, never a retrieval instruction. Percent-encoded slash is a pointer delimiter;
slash inside a key must use the pointer `~1` escape.

Concrete map or canonical zero-based array traversal is supported below `$defs`.
Array indices have no leading zero, sign, `-` end marker or overflow. The resulting
target must be a supported schema when compiled. Unknown keywords and remote refs
cannot hide in a referenced target. Visiting/visited cycle checks use the actual
target Node pointer, so alternate encoded spellings cannot conceal a cycle. `$ref`
sibling assertions and unchanged exported local schema semantics remain enforced.

## Admission and evidence meaning

Fragment scratch reserves its conservative encoded-byte upper bound before Vec
growth; token scratch reserves its encoded-token upper bound before String growth.
Decoding, traversal and UTF-8 checks spend the existing remaining work; retained
scratch is charged cumulatively with no refund. Bounded source/AS/CPU/output and
existing native quiescence/authority barriers remain unchanged. These logical
charges do not claim every standard-library/BTree/scanner allocation is measured.

Primary sources inspected: RFC6901 §§4/6/8,
https://www.rfc-editor.org/rfc/rfc6901.txt; JSON Schema 2020-12 Core §5,
https://json-schema.org/draft/2020-12/json-schema-core.html. Prepared public
Draft202012Validator independently checks authored assertions and exported schemas.
The retained initial independent-oracle disagreement on an encoded leading slash
is a failed fixture/profile expectation, not relabeled confirmation.

Whole Q08/Q09, complete normalized model/component registry/NFC/parity/expansion,
clean task exit/independent review, platform/support/license/distribution and release
readiness remain separate unfinished obligations.
