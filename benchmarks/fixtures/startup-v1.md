# Native startup budget fixture V1 — proposed boundary and cache preparation

The primary commands are uninstrumented human-format `flow --help` and
`flow --version`, each in a fresh process with no Python/config/workspace/network
initialization. `help`/`version` spellings, JSON and optional observation on/off are
behavior/overhead controls, not pooled with the primary latency population.

The proposed confirmation unit is a block containing both primary invocations in
the preregistered randomized order; its value is the maximum parent launch-to-reap
wall duration. Requiring the p95 bound of this block maximum to meet 50 ms is
conservative for each command, not a mixture that could hide a slow command.
Every invocation must also have complete essential output, expected semantics,
reap/pidfd death and output EOF. Output-capture/EOF, observer, preparation,
warmup, evidence/fsync and owned cleanup costs are retained separately, never
subtracted or erased. This precise primary/secondary boundary still needs approval.

Warm-file-cache preparation includes the actual executable, ELF PT_INTERP and
all selected regular files from a successful bound loader/startup trace. Kernel
loading of PT_INTERP precedes the exec trace stop and must not be omitted. Selected
files are read in bounded chunks, hashed, metadata checked, and mincore snapshots
recorded. Discovery/hashing itself touches caches and is disclosed preparation.
This does not establish a complete arbitrary runtime dependency closure.

Linux mincore is an instantaneous, unlocked snapshot. Its upstream v6.18
`can_do_mincore`/`do_mincore` deliberately returns all-one vectors when permission
would expose another owner's cache information. This candidate conservatively
trusts only owner-matching observations; other cases stay UNVERIFIABLE even if
raw bits are all one. No root privilege, ownership change, page locking, global
cache eviction, network service or tracing-package installation is introduced.

Future warm confirmation must bind the exact file set and preparation method,
perform owner-visible pre/post checks for every measured invocation, and retain
native major/minor fault and IO accounting. Snapshots can become stale immediately;
they do not prove continuous residency, CPU/TLB warmth or a clean machine. Cache
uncertainty, post-launch faults, product failure and slow tails stay outcomes and
cannot be retroactively dropped as harness invalidity. The current helper always
denies warm/cold performance qualification. A separate approved cold regime needs
an actual isolated-machine/cache capability; no cold claim follows from page bits.

The existing untraced runner uses uncontrolled caches and fixed exploratory
rotation. It is not this approved randomized warm-confirmation driver. The fixed
20/200 block counts remain a proposal, with all preparation charged. B01/B02,
target/default approval and independent review stay open. This budget component
does not complete PB-01's passive-inspect/offline Python/YAML/clean-install scope;
LF-T008/LF-T042 and other real platform/qualification obligations remain required.

Primary interface references inspected for this candidate:
- https://man7.org/linux/man-pages/man2/mincore.2.html (man-pages 6.19 rendering)
- https://raw.githubusercontent.com/torvalds/linux/v6.18/mm/mincore.c
- Actual `/usr/include/sys/mman.h` and live kernel/libc/header digest in each probe.
These references/observations are not qualification of every distro patch or VFS.
