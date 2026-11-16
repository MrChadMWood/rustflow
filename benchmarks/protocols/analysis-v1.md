# Candidate analysis method — B01 exact order bounds V1

This is a proposed, executable math method for prospective review. It is not an
operator approval, a measured performance result or a release gate. Source and
method bytes are pinned together in an immutable analysis manifest.

## Quantile and paired estimands

For n declared IID/stationary latency draws, empirical p95 is X_(ceil(19n/20)).
The smallest finite upper rank r satisfies
`160 * sum(k=0..r-1, C(n,k)*19^k) >= 159 * 20^n`.
That supplies a one-sided distribution-free bound at confidence at least 159/160;
Bonferroni over eight predeclared primary workloads gives familywise error at most
1/20. Independence/stationarity are assumptions to establish externally, not facts
that a JSON boolean or this math proves. Ties are conservative. At n=200 the
empirical rank is 190, the ordinary 95% upper rank is 196, and this eight-comparison
upper rank is 198. The latter is not silently replaced by the former.

The reuse proposal's estimand is the population median of paired log end-to-end
speedup (forced-full baseline time / reused time) on the fixed 100-task/80%-eligible
fixture. Its empirical quantile uses the lower middle rank ceil(n/2). Exact ratio
ordering is equivalent to log ordering, so no floating logarithm is required.
Choose the largest lower rank r with
`160 * sum(k=0..r-1, C(n,k)) <= 2^n`.
Its coverage numerator is the complement of that sum. At n=200 r=82. Comparison to
the 3x target uses exact u128 cross products of positive u64 duration pairs.
This is a median paired-log estimand, not a geometric-mean or universal speedup
claim; it remains subject to operator review before confirmation.

Binomial weights use fixed 160-limb unsigned storage and exact small-integer
recurrences/divisions for at most 1000 measured draws. No floating probability,
underflow-prone tail computation or dependency-selected bigint is used. Invalid
or oversized inputs reject before numerical allocation. Rank proofs retain exact
hexadecimal numerator/denominator integers for independent recomputation.

## Outcomes and practical bounds

All planned warmup/measured slots must appear once. Product failure, timeout or
resource-limit outcome, even in warmup, yields FAIL; it cannot be filtered or
called a slow tail. Named harness invalidity retains the slot and yields
INCONCLUSIVE without unapproved replacements. The original fixed sample counts
are not changed after seeing outcomes. Missing IID, randomized-pair, matched-
contract or full-accounting assumptions block the relevant inference.

An empirical p95 above the release budget fails the observed criterion. A point
estimate within budget but no finite bound, or an upper bound crossing budget, is
INCONCLUSIVE. A bound within budget is WITHIN_DECLARED_BOUND on the declared data
and assumptions only. The paired median applies the corresponding lower bound.
Equality satisfies the approved at-most/at-least direction.

Memory quantities require actual coordinator-peak byte declarations, not logical
reservations or uncalibrated root wait4 peaks. Their maximum is an observed-sample
check, not a population/universal peak bound. Handoff differences retain signed
large-minus-small byte deltas instead of clamping negatives. Compressed package
bytes require one exact declared artifact. Nanoseconds/bytes are canonical u64
decimal strings; signed deltas and ratio cross products cannot wrap.

The analyzer accepts only explicitly synthetic document fixtures or exploratory
PILOT input, with digest-verified source provenance and bounded JSON. It cannot
consume a relabeled CONFIRMATION declaration as approved evidence. Numeric verdicts
never set performance_qualified, confirmation_accepted or B01/B02 closure. Real
confirmation must separately join approved protocol, real source/target/fixture,
complete raw accounting, all applicable cases and independent review.
