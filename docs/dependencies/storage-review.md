> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# LF-T005 storage dependency delta — 2026-10-16

Internal candidate development under `docs/decisions/dependency-preparation.md`.
Reviewer: OpenCode implementation agent; self-review, not release clearance.

rustix 1.1.5 (`fs`, `process`, default `std`) provides safe owned-descriptor
openat/mkdirat/rename/sync/stat and effective-UID operations. This keeps original
product code free of unsafe/FFI while qualifying actual filesystem boundaries.
Its archive SHA-256 is
`891efababe418670775f199f0d233d84843c227a0949a883ce15b37c78d6629d`.
The MIT permission texts for rustix and linux-raw-sys were inspected; select
their MIT option and retain notices. The initially blocked license/script
decisions are preserved in the initial inventory. OSV returned no known findings
for that exact graph at the recorded observation time; this is not proof of no
vulnerabilities.

The inspected rustix build script selects a target backend and compiles small
compiler feature probes under OUT_DIR, then removes its own probe artifact.
It does not fetch network content. No experimental rustix cfg or host-native
optimization is selected. Upstream syscall/assembly/unsafe code is inventoried
separately; the project-owned `unsafe_code = forbid` lint remains in force.
The new graph also activates standard-library features on bitflags/libc in its
all-target graph. Windows packages are transitive source inventory, not support.

rusqlite's `load_extension` feature is added solely to call the safe
`load_extension_disable` API explicitly. Its DbConfig enum does not expose the
equivalent C option. The unsafe enabling/loading APIs cannot be called under
the product unsafe prohibition. This feature changes no bundled SQLite compile
option; the fresh candidate probe verifies that SQL loading returns
`not authorized` after explicit disable. No extension is loaded.

The actual filesystem at the repository is btrfs, not the historical proposed
ext4 lane. It receives an explicitly provisional Linux x86_64 storage fixture;
no broad filesystem/platform support is inferred. Source incorporation and
clean probe evidence are a delta to LF-T002, not a rewrite of its older receipt.

Primary SQLite source inspected on 2026-10-16:
<https://sqlite.org/releaselog/3_53_2.html>. It explicitly lists the inherited
WAL-reset fix and exact source ID
`2026-06-03 19:12:13 d6e03d8c777cfa2d35e3b60d8ec3e0187f3e9f99d8e2ee9cac695fd6fcdf1a24`,
plus sqlite3.c SHA3-256
`44fd61b9f93b4155105cb2d80c957ae6c64a8b5bd6ed51a4992f0dbd438e4e11`.
Qualification must compare those source bytes and the actually linked engine,
then exercise real writer/checkpoint connections. The host's custom SQLite
3.53.3 `...alt1` build is unreviewed and must reject even though its friendly
version number is newer.
