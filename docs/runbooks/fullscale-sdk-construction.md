> **Implementation reference — pre-r3.2 candidate.** This page describes the
> supplied earlier implementation or its exact fixtures. It is not the initial-release
> target, an active work assignment or a release prerequisite. The
> [adopted scope](../architecture/initial-release.md) supersedes old mandatory constraints here.
> Preserve useful behavior evidence; replace withdrawn restrictions in the owning
> R32 implementation task. Proposed/current command support must be checked against code.

# Selected-profile full-scale public SDK construction — RF-A17

The ordinary public SDK witness constructs10,000tasks and20,000DATAedges using
the PB-02 topology: edges(i,i+1),(i,i+2) and(0,3),(0,4),(0,5). Task bodies raise
if executed. A tiny source loop uses only public DAG/task/output references;
native capture, verified SDK, candidate transfer, normalization and authoritative
construction commit are the normal public compile path.

## Explicit finite admission, unchanged defaults

All shipped profiles, control limits, pins and product26462ba83ba… remain unchanged.
Each experiment freezes a separately identified CANDIDATE_UNQUALIFIED profile
before use. Neither its selection nor success promotes target/profile support.

| Case | Important selected reservations | Result |
|---|---|---|
|v1:100nodes|1MiBtransaction,2Mwork,10sreader,30sinvocation; stock16MiBWAL|INIT refuses existing WAL≥128×transaction rule; no workspace|
|v2:100nodes|v1 plus128MiBWAL|100tasks/200edges commit, source-free inspect/replay agree|
|v3:1,000nodes|exact1,000/2,000graph;4MiBmetadata,8MiBtransaction,1GiBWAL,32Mwork,256MiBmemory,1MiBquery|commit and source-free inspect/replay agree|
|v4:10,000nodes|exact10,000/20,000graph;32MiBmetadata,64MiBtransaction,8GiBWAL,320Mwork,1GiBmemory,16MiBquery|commit and source-free inspect/replay agree|

v3/v4 retain10sreader/30sinvocation and the stock3sprocess deadline. The4.883second
v4CLI wall sample includes later native work; it is not a longer builder-process
deadline. Byte/work/memory/WAL selections are admission reservations forecast from
smaller representations, not minimal requirements or demonstrated linear scaling.
Query_rows remains128. Full deltas/profileIDs/raw hashes are retained per case.

The one-off external guards use a1GiBper-process address-space stop,60swall stop
and regular-file limits64MiB(v1–v3)/128MiB(v4), including workspace/memfd files.
These are measurement guards, not product hard-memory qualification. Linuxwait4
maxrss636,396KiB at v4 is not simultaneous whole-tree memory or memfd backing.
No p95/speedup/native planning/history-strata qualification follows from one run.

## Complete graph and useful passive inspection

Independent physical verification checks every task path, DATAedge, input/output
binding and literal null, native Definition/SourceMap CIDs, canonical stored
members and all three compact-copy links.10,000nodes live inside one Definition
record; there is not one SQL row per node. The v4Definition payload16,652,537bytes,
SourceMap2,289,231bytes and full construction18,944,818bytes commit atomically.
Runtime task admissions/completions/Result records stay zero; builderexit is
observed QUIESCENT/0 and SOURCE completes.

After the actual source.py path is removed, public SOURCE inspect and original
compile replay return identical original data and all10,000task contracts. SOURCE
contract-validation detail honestly reports OMITTED_RESOURCE_LIMIT. A separate
SQL export of the complete Definition is inspected through the public native
portablelf/1 API:16,652,697bytes, exact native envelope/CID and complete graph.
This is not a public workspace-to-portable export API claim.

Replay may append an OWNER_ACQUIRED fact/workspace projection. It does not add
construction/launch/task execution or change the original SOURCE terminal result.
The retained before/after observations distinguish bookkeeping from reexecution.

## Exact/over and dense-output controls

The v4positive fills both selected graph limits. Independent node+1 and aggregate
edge+1 attempts under the identical profile return RESOURCE_LIMIT without a
Definition; the edge+1 control adds one CONTROLedge to the20,000DATAedges. Each
negative verifies complete SDK graph/naming/token state unchanged before rethrow,
then native observes successful bounded authoring rejection. Dense1,024outputs
commit under the separately identified v2profile;1,025outputs refuse. No task
body executes in any case.

The product is byte-identical to accepted construction-members evidence, so its
source-bound byte/depth/node/frame/aggregate, seals/hash/subject/EOF/nonzero,
native-bypass/stale-authority, exact transaction/rollback/history/replay and
compatibility controls are explicitly inherited rather than rerun. This does not
convert those earlier controls into newly executed tests.

## Retained failures and execution chain

`qualification/progress/LF-T011/fullscale-admission-v1` keeps its refused profile
and exact executed driver. v2nativecompile succeeded before its observer confused
plain SHA256 with the native sha256: prefix. The corrected observer then caught
an overbroad all-table replay-equality assertion; finalization records legitimate
owner bookkeeping separately. Both corrections retain original drivers/results
and do not rerun native compilation. v3/v4 and boundary/inspection witnesses keep
their wrappers, exact shared executed drivers, frozen sources/profiles and raw
commands/logs. Aggregate hashing binds that complete chain independently of the
accepted product/build source identity.
