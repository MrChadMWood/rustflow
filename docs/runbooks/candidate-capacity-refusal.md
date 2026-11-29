> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Known candidate-capacity refusal — RF-A17 prerequisite

This records the accepted refusal-only product cut40343043…. The later
[native-owned output slot](candidate-output-slot.md) adds a separately bounded bulk
lane after inline preflight refusal. The historical12/16task outcomes below retain
their original source scope; current default-profile candidates can reach native
validation through that lane before the separately retained store refusal.

The verified Python builder preflights its complete definition/source-map response
before transmitting any candidate byte. Existing numerical limits are unchanged:
decoded depth32, nodes4096, string characters/cumulative UTF-8 bytes16384, integer
representation length20, frame16384 and shared aggregate65536.

`Channel.prepare` returns immutable framed bytes without charging or socket I/O.
`send_prepared` rechecks current remaining capacity and charges the full frame
before attempting I/O. Only a typed local capacity exception from candidate
preparation is translated to the existing bound `AUTHORING_REJECTED` response,
code `AUTHORING_RESOURCE_LIMIT`, null diagnostic and diagnostic_omitted=false.
Actual sends are outside the handler. No allowance is reserved or refunded to
guarantee that the rejection fits; if it cannot fit, the failure stays unqualified.

Native validation must match source/environment/channel bindings and observe a
successful complete exit before the authoritative writer can persist
REJECTED_NO_DEFINITION. This is refusal testimony, not successful native validation
of the oversized candidate. No task executes and no Definition is committed.
Construction side effects remain NOT_RECONCILED, not rolled back.

Partial frames, socket errors, deadlines, nonzero exits, missing EOF and malformed
protocol remain outside that recovery proof. Malformed-type failures and Python's
huge-integer string-conversion ValueError are not caught as capacity. Traversal
may encounter a capacity limit before an invalid later member; it does not promise
whole-object validation or malformed-data precedence. Optional geometry fallback
likewise catches preparation capacity only, never arbitrary ValueError or an
attempted send.

## Measured existing gates

[Observer receipt](../../qualification/progress/LF-T011/candidate-transfer-boundary-v1/receipt.json)
and [gate validation](../../qualification/progress/LF-T011/candidate-transfer-boundary-v1/gate-validation-v2.json)
bind14copied-source cases at preceding product261188c6811…. No production
instrumentation, profile or limit changed during measurement.

| Case | Observed gate |
|---|---|
|6tasks|Commit preflight60,760≤65,536; public compile succeeds|
|7tasks|Candidate transfers/normalizes; commit preflight68,255>65,536 refuses|
|8tasks|13,269-byte candidate transfers/normalizes; preflight75,750>65,536 refuses|
|12tasks|19,270-byte representation; decoded bounds fit but frame16384 refuses|
|16tasks|25,274-byte representation,19,811stringbytes; decoded-string bound refuses|
|1,024tasks|Observer computes1,540,180candidatebytes; no candidate transfer|
|128outputs|15,876-byte candidate fits wire/normalizes; storepreflight88,801 refuses|

The observer serializes/traverses before the original bounded check, so large
representation sizes are observer-computed, not proof of unchanged-product
serialization/transmission. Store numbers measure the existing conservative
`4*outcome + members + state +64` preflight, not physical writes or demonstrated
minimum storage. Extra traversal/log mirroring prevents performance inference.

Raw records retain the completed run's initial archive-path exception: the helper
accepts only in-repository binary paths. `finalize.py` subsequently archives an
owned raw copy; failure.json and the exact executed observer-source.py remain.
Current probe.py differs only in its repaired archival tail. Gate validation is
separate from archive completion and does not qualify scale.

## Controls and next boundary

Pure-bootstrap controls cover exact/over decoded/frame/aggregate limits, escaped
and UTF-8 serialization, untouched preparation state, one send charge and no
fallback after transport failure. Real public12/16task overflows use observed
rejection→corrected new intent→source-free original inspect/replay→collision→
ordinary next work. Nonzero exit, partial candidate EOF and forged subject remain
unfinished/refused rather than acquiring terminal SOURCE recovery.

This increment changes known-overflow diagnosis/recovery, not transfer capacity.
Store7/8task and dense-output refusals remain separate. RF-A17 stays OPEN for an
actual full-scale public SDK/definition/source-map transfer, exact/refusal/dense
output and native commit/inspection witness under a justified finite profile.
