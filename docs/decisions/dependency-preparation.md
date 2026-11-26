# Dependency preparation authorization

Date: 2026-10-16. Tasks: LF-T001, LF-T002; later LF-T045.
Design: D02, D20. Requirements: LF-ENG-003/004/006, LF-INT-007,
LF-SEC-014, LF-VER-009.

The user selected **Authorize preparation (Recommended)** in response to:

> May I acquire and build the dependencies needed by LF-T002, including a
> project-local Python environment for the missing jsonschema test dependency?
> I’ll record exact sources, resolved versions, licenses, build scripts, and
> advisory results before incorporation, as the project requires.

Authorized scope: public dependency downloads and project-local builds after
source/license/advisory review. Unresolved findings continue to block affected
incorporation. No global installs or public releases are authorized by this
decision. Installed Rust/Cargo and Python may be used for the original bootstrap
tools. Dependency preparation and offline verification remain separate stages.

This is acquisition/build authorization, not a statement of source ownership,
namespace clearance, target support or distribution approval. For the current
source license, see [NOTICE.md](../../NOTICE.md). Exact inventories and changed-input requalification
belong to LF-T002; final distributable clearance remains LF-T045/B03.
