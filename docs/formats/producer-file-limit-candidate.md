> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Finite native argv producer file limits — candidate lane

Managed argv output launch requests now include canonical decimal string
`file_size_limit_bytes`. The finite range is 0 through i64::MAX; infinity
sentinels, numbers/null/bools and noncanonical strings reject. Zero means no
regular-file growth, not unlimited. Ordinary argv without the field keeps its
existing contract; isolated Python bootstrap requests cannot silently acquire
this extension. Managed output intents require the exact expected byte count to
match the opaque committed launch's file-limit selection.

The limit enters the launch request digest and is checked against the selected
staging capacity before spawn. Only the fresh, single-threaded trusted namespace
gate applies it, after durable permission and before spawning any target code.
It sets both soft and hard RLIMIT_FSIZE through the already-enabled rustix process
API, then reads both back. No pre_exec callback, product unsafe or new dependency/
feature acquisition is used. The coordinator's own resource limits are unchanged.

Limited argv uses a nine-byte gate-internal acknowledgment: status byte followed
by the read-back/requested finite u64be value. Only the verified gate owns this
private endpoint; target stdin is null and target output is the bounded log pipe.
The parent reads/validates it under the original owner/task deadline. Failure to
set/read back the exact limit returns FILE_SIZE_LIMIT_UNAVAILABLE and stops/reaps
before target execution. A lower inherited hard maximum is not silently raised
or downgraded; unsupported enforcement never falls back to an unlimited target.
Worker stdout is never interpreted as enforcement authority.

The exercised Linux kernel preserves the hard limit across exec and ordinary
descendants. Actual producer/child probes cannot raise it. Appending one byte or
ftruncate beyond the bound fails and leaves staged size at the cap, with no Result
commit. Empty output under zero succeeds; pipes/control/logs are separately
bounded, not regular-file-size targets. Test producers use -B so isolated startup
does not write bytecode caches under a restrictive limit.

Output intent and commit receipts retain `producer_file_size_limit_bytes` as the
committed bound. Internal file-output bound-contract v2 changes the exact schema
digest, so earlier unbounded candidate records/workspaces reject rather than gain
an implied enforcement claim. There is no migration, baseline reseal or change
to ResultRecord content identity. Replay uses the same bound request identity.

RLIMIT_FSIZE is a per-regular-file growth bound for this candidate process tree,
not total bytes written, aggregate filesystem usage, a managed-path-only quota,
CPU/memory/process-count enforcement, or hostile same-user isolation. Multiple
other files can consume space; aggregate staging/global reservations, complete
namespace/capability/target profiles and disk/power-loss qualification remain
separate. Native 1 MiB/5 GiB commits and passive reopens now have exploratory
release-build evidence with committed workspaces retained. A dev-build deadline
failure remains recorded separately. Full resource/IPC metrics and the fault
sweep remain LF-T007 work; no B02 support/default or B01 performance approval is
inferred.
