# LF-T010 working candidate diagnostic-envelope refinement

Implementation refinement, not operator approval or a frozen-baseline revision.
Affected: D04.3/D15, LF-YAM-007/009, LF-SEC-012, LF-T010/LF-T013/LF-T040,
VT-YAM-007, Q08/Q09; later blueprint call-site chains remain LF-T012 work.

Extend the **working** `schemas/command-result.schema.json` candidate with bounded
passive diagnostic spans and optional source details for validate-yaml/schema.
Keep the established machine error code/category/exit, data:null and one terminal
envelope. Original baseline schema/archive bytes are untouched. This is not the
LF-T013 public-format freeze or approval of alternate identity bytes.

Passive diagnostics bind raw consumed-byte SHA256 and an operator path display
label. They deliberately do not fabricate a SourceSnapshot/SourceMap identity,
retained source record, container range, missing token, implementation resolution
or expansion site. Working diagnostic spans are named separately from the retained
records schema's SourceSpan contract. Preserve actual duplicate/constraint/instance
origins; null/unavailable remains explicit where no qualified location exists.

Bound private diagnostic payload/framing before allocation/transport, spend only
remaining source/schema work, retain exit/EOF acceptance barriers and preserve a
fixed essential error when diagnostic budget is exhausted. Record that omission
as DIAGNOSTIC_RESOURCE_LIMIT, never a structural PASS or invented evidence.

Invalidate affected CLI/startup and product receipts. Retain previous evidence,
create immutable startup-v8/performance-v16 draft bindings with null approval, and
record fresh source/binary/profile-bound regressions. Prior isolated candidate and
native import receipts retain their exact old source scope. No task exit, complete
Q08/Q09, performance/support/license or release qualification follows.
