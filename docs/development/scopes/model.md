# Model boundary
Use with the [development workflow](../WORKFLOW.md) and [native acceptance decision](../../adr/native-acceptance.md).

Model owns portable validated meanings and serialization, not physical SDK/provider implementations. No endpoint parsing, provider-name dispatch, filesystem/network execution or embedded provider script belongs here. A generic implementation descriptor is acceptable; a list of vendor-specific variants is not.

At public JSON boundaries validate structure before indexing mutably. Missing, absent, null, failed and unverified are different states. Prefer typed IDs, declared output sets and state enums after admission; keep canonical wire goldens stable unless a real semantic revision is approved. A descriptor's accepted grammar must match what runtime can actually execute.

Before adding fields, identify the user journey and which layer owns them. Check both binder and descriptor constructors against primitive inputs, malformed nested objects, invalid late members and unchanged-on-error behavior. Do not expand a small provider grammar into a general plugin language just to pass a conformance example.
