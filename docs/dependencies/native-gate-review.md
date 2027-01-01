> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Native gate candidate helper review — 2026-10-16

Scope: LF-T006 internal Linux user/PID-namespace experiments. No distribution,
public support or general sandbox claim. Existing dependency-preparation
authorization applies. This is a self-review, not independent release review.

Selected installed helper: `/usr/bin/unshare`, util-linux 2.42.2, byte identity
already retained by the successful namespace probe. Gentoo's installed package
register identifies repository `gentoo` and the package's mixed license set.
The exact upstream `sys-utils/unshare.c` at tag v2.42.2 was inspected: it grants
GPL-2.0-or-later. `git ls-remote` resolved the peeled tag to
`f44509230b9f8224993b8c6157f85888359a64e1`. This is source provenance, not a
claim that the locally installed binary is bit-identical to an upstream build.
The helper is invoked through a narrow fixed CLI, not linked or redistributed.

Inspected sources:
- https://raw.githubusercontent.com/util-linux/util-linux/v2.42.2/sys-utils/unshare.c
- https://api.github.com/repos/util-linux/util-linux/security-advisories

The published advisory set is **not empty**. GHSA-4558-p62c-vv5v affects wall/write;
GHSA-55fx-f4gg-cfhj affects nsenter --join-cgroup; GHSA-m25x-3hj9-m26f,
GHSA-8f2p-47x3-43mv, GHSA-rh77-686x-2f2m, GHSA-67r7-8m5w-22wx,
GHSA-8gj5-72r3-428g, GHSA-g8wm-75wr-g2vh and GHSA-qq4x-vfq4-9h9g concern
mount/libmount paths; GHSA-h4rw-gv36-wmp5 concerns libblkid partition parsing.
None is clearance for the entire installed suite. This candidate invokes only
`unshare --user --map-root-user --pid --fork --kill-child=KILL -- ABSOLUTE_GATE`.
It uses no mount/UTS/bind/persistence/nsenter option, shell fallback or privileged
helper. The inspected unshare source does not link libmount; actual `ldd` showed
only libc and the ELF loader. Those unselected tools and advisory paths are not
part of this narrow invocation. Any helper/flags/library/host change requires
requalification; package-wide release clearance remains open.

The selected source establishes its child death signal and checks the original
parent pidfd before executing the gate. The project independently binds the
namespace-init process using pidfds, start/boot identity and namespace identity.
It clears inherited environment and sends no user argv to an executable before
the native gate receives a store-issued grant. Kernel namespace cleanup and
helper behavior remain subject to actual boundary tests.

The safe rustix `event` API is enabled for pidfd polling. No new package source
is added; the refreshed feature/source inventory must pass before incorporation.
No project-owned unsafe or post-fork callback is introduced.
