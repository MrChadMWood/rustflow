# Finite future-rule calendar activation

Implementation direction for LF-DX008, not acceptance or qualification.

Native TIME compilation now selects the portable finite TZif v2/v3 POSIX footer
compiler. The required workspace contract changes from `partition-time:1` to
`partition-time:2`. The existing key owns TIME/calendar meaning; no extra registry
or capability key is needed. Keep `partition-invocation:3`,
`partition-window-inputs:1`, SQL/catalogue domains, lf/2 headers and standalone
record lf/1 unchanged. Matched old readers remain usable; crossed access refuses
in both directions. Do not migrate, relabel or reseal old stores.

Exact bytes and an explicit finite horizon remain mandatory. A nonempty footer
uses the V2 calendar descriptor and finite POSIX mode. Empty footers preserve V1
identities, intervals and work streams. Unsupported leap seconds/versions and
unproven pre-first-transition history still refuse. The footer must agree with the
last explicit offset where a later representable second exists; an unspecified or
contradictory retained boundary is corruption, not a missing partition or source
selection refusal. Candidate registration reports its actual invalid boundary.

One native compiler is used for registration, point/window inspection, immutable
invocation pins and reconstruction. Original owner/cut/space/Definition and actual
producer/output/admission/permission proofs stay separate from retained immutable
calendar derivations. No ambient timezone database, task-derived anchor, scheduler,
writer or implicit remote lifecycle is introduced.

Before activation acceptance, prove genuine future-rule registration and query
refusal/correction, DST fold/gap and sparse members, actual worker partition pins
and complete persisted materialization coordinates, source-free history and
populated matched/crossed time1/time2 readers. Preserve previous evidence and run
the exact source-aware dependency/importer preflight before expensive campaigns.
Native full-path limits and independent actual-packet review remain mandatory.
