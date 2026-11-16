# PB-05 finite key-spool reference — no native lifecycle/RSS qualification

This LF-T044 proposal selects a narrow prespecified string-key stratum for the
million-map budget. It does not qualify full PB-05, LF-T017/LF-T018/LF-T019 or
arbitrary typed business-key semantics. B01/B02 remain open.

Each physical spool row is exactly eight ASCII bytes: `k` followed by seven
decimal digits. The closed key domain is string ranks 0 through 999,999. ASCII
keys are already NFC; no general Unicode/type-tag/normalization test is claimed.
Source row ordinal is the byte offset divided by eight and is retained separately
from key identity. One million rows occupy 8,000,000 real logical bytes, not a
declared lazy count. Ordered rows enumerate increasing keys; reversed rows retain
decreasing source order. The late-duplicate control replaces only the final key
with the first key. Explicit controls permit other in-domain source orders.

The retained UTF-8 case document uses canonical u64 decimal strings for counts,
exact closed fields, row count, dimensions, format, file size/digest and variant.
Unknown fields, duplicate JSON fields, alternate encodings, unsafe file paths/
types, wrong size/digest, malformed/out-of-domain keys and scenario relabeling
reject. Empty discovery retains an actual zero-byte spool and case document.
Two-dimensional cross products check each u64 dimension and product against the
one-million-row reference cap before any directory or spool is created. A zero
dimension produces an empty retained manifest regardless of dimension order.
This cap is fixture input, not an approved product default.

The staged file is the disk-backed row spool. A fixed 125,000-byte bitset indexes
the finite key universe; a 65,536-byte read buffer validates the whole file without
retaining all rows in RAM. When a duplicate is found, validation continues across
the bounded spool, then a disclosed bounded second read locates the original row.
Both row ordinals and the duplicate key are reported. Main scan, duplicate lookup,
JSON read and digest work are separate; no second-pass cost is hidden. Fstat
identity/size/timestamps are checked before/after reads. A duplicate never becomes
reference admission, and even valid keys grant no native execution permission.

The recorder physically generates/checks million ordered, million final-duplicate,
1000-by-1000 cross-product, reversed and empty cases. It retains exact case bytes,
spool SHA256, rows/bytes/work counts and observed owned-inode cleanup, using the
source-bound generator to reconstruct larger raw spools. Sixty-second loop checks
are cooperative, not hard kernel IO deadlines. Logical bitset/buffer bounds are
not measured RSS caps, quota enforcement or hostile concurrent VFS qualification.

Native sealed expansion, source provenance/effect contracts, general normalized
typed keys, paged scheduling frontier, actual workers, full lifecycle counts,
triggers, giant-key and high-fan-in/out regimes, measured process-tree/RSS and
prospective approvals remain required. Native lifecycle is NOT_RUN, not simulated
success inferred from one million parsed rows.
