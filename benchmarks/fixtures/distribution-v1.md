# Distribution inventory/byte-accounting references — not product packages

LF-T044 proposes two finite archive-accounting strata: NATIVE_SDK and
NATIVE_SDK_WEB. These are real synthetic ZIP files containing unmistakable
reference payloads, not native executables, usable SDKs, wheels or functioning
browser bundles. They cannot qualify LF-T042/Q31/AT-X17/PB-01, installation,
licensing, support or compressed product-size budgets. The product's LFAR reader
does not gain ZIP import support from this benchmark helper.

Both variants require native payload, SDK, worker bootstrap, build metadata,
capability metadata, notices and schema component roles. Browser capability is
mandatory in both. NATIVE_SDK declares delivery embedded in the native payload;
NATIVE_SDK_WEB declares bundled HTML, script and style roles and requires all
three. Metadata declares offline assets and no runtime Node; those declarations
do not prove working embedded browser functionality. Reference build identity is
NOT_AVAILABLE. Synthetic notices do not invent a release license or permissions.

The selected inventory is external to the archive. Removing a required role from
both cannot produce a favorable smaller result. All member names, sizes and
SHA256 digests must match; unselected/duplicate/case-colliding/traversal names,
links, encrypted/unsupported members and forged outer bytes reject. This finite
reference accepts ASCII paths, classic single-disk ZIP with empty comments/extra
fields, regular Unix entries, contiguous local records and stored/raw-DEFLATE
methods only. ZIP64 and data descriptors are outside this reference profile.

Encoded archive size is measured from the actual whole file, including local
headers, central directory and end record. Compressed member bytes and container
overhead are separate. Every decoded member is streamed to its actual DEFLATE end,
bounded independently of declared lengths, and checked for full length, CRC and
SHA256. A forged short declared length/prefix CRC/digest cannot hide remaining
decoded data. No extraction, installation, import, payload execution or network
access occurs. The verifier retains all archive read IO, hash/decode work and
CPU/wall costs; duplicate hash/preflight/member rereads are not erased.

Before constructing ZipFile metadata, inspect the final classic end record and
cap the central directory to 16,384 bytes and 32 members. Encoded archive and
aggregate decoded caps are each 8 MiB; each member is at most 2 MiB and capability/
build JSON at most 4096 bytes. Case JSON is at most 65,536 bytes, strict UTF-8,
closed-field and explicit DOCUMENT_REFERENCE/synthetic. Read requests are capped
at 65,558 bytes (the ordinary 64 KiB buffer plus the ZIP end-record lookback).
These are lab fixture limits, not approved product defaults or a replacement for
40/80 MiB direction budgets. Python/zipfile/zlib allocations and runtime versions
remain additional and require actual profiling for any RSS claim. Cooperative
30-second checks do not establish hard kernel IO deadlines or hostile VFS safety.

Create-only generation uses fixed timestamps/modes, real DEFLATE, file/directory
fsync and exact raw hashes. Runtime Python/zlib versions are retained rather than
claiming cross-toolchain byte reproducibility. Cleanup checks unchanged owned
inodes before unlink, observes absence and removes the empty private scratch.
Real source/build/lock/inventory bindings, executable/SDK version discovery,
offline browser/workflow functionality, clean Rust/Node-absent install images,
notices/dependency obligations and B01/B02/B03 approvals remain required.
