# Test scope

The acceptance catalog is `contracts/acceptance.json`; each case names the
command that proves it. Existing test/fixture files describe current
implementation behavior.
They include useful invariants and legacy restrictions scheduled for replacement.

Keep atomicity, stale-claim rejection, immutability, malformed-input, secret,
deadline, reachability and honest-uncertainty oracles. Update tests that demand a
singleton run owner, no retries, exact candidate host/Python builds, a private-only
lineage format or loopback-only catalog as their feature changes. Exact predecessor
readers, old-format migration and source-cut archive replay are optional historical
diagnostics, not initial-release requirements. Do not label a mocked or expected
refusal check as proof of the new positive user journey.
