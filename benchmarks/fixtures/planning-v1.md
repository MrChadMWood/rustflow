# PB-02 graph/history reference fixture V1 — not native plan performance

There are exactly 10,000 nodes, ordinals 0..9999. Edges are every (i,i+1) and
(i,i+2) within range, plus (0,3), (0,4), (0,5), sorted lexicographically. Counts
are 9999+9998+3=20,000, with no duplicate/cycle/self/unknown edge. All edges are
declared parent-value dependencies for this conservative changed-output reference.
No task body, semantic scheduler, native Plan or execution permission is created.

The unchanged case has no local version delta. The sparse control changes node
9900 from version 1 to 2 and affects precisely 9900..9999 (100 nodes, 1%). The
dense control changes node 0 and correctly affects all 10,000 nodes. Explicit
control seeds are allowed as E0 oracle vectors, not as a replacement primary case.
All baseline versions are 1; current versions are 1 or 2. A source-bound delta
index pins graph, both version images, synthetic fact cuts and projector version;
lost/stale/omitted delta information rejects, never reports unchanged.

The binary graph is little-endian u16 source/target pairs (80,000 bytes); version
images are 10,000 little-endian u32 values each. Unrelated retained-history rows
are little-endian u32 ordinal and fixed tag 0x554e524c, eight bytes per row. The
defined strata are 1,000/10,000/100,000/1,000,000 actual rows. History therefore
grows to 8,000,000 real bytes, not merely a declared million-row counter. Every
row is checked; malformed/duplicate/relevant-scope records cannot be ignored.

The native reference traverses descendants from verified seeds and compares with
an independent full parent scan; Python additionally recomputes closure by a
different topological construction. Unchanged reference closure visits zero nodes
and zero child edges; the tail closure visits 100 nodes/197 child edges; dense
closure visits 10,000/20,000. These traversal counts are not whole-query complexity.
Fixture admission still reads/hashes/verifies graph, version files, index and full
history, compares 10,000 versions and builds adjacency. Full-reference history
validation is one physical pass, shared with admission, never counted as a second
unobserved scan. All work scopes/bytes remain separate and inclusive.

This is a deliberately simple reference, not LF-T014/LF-T016/LF-T031's persistent
native planner or a proof that production ignores unrelated history. Native warm
stored-plan p95, store queries/index updates, actual accepted-fact cuts, cold/warm
regimes, worker/output/check semantics and 250 ms acceptance remain unrun. Actual
native scenarios must agree with this oracle and charge validation/preparation/
maintenance/exit and physical IO, not claim success from model counters alone.
