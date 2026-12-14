# Static catalog design

The first question is “what is included in this snapshot?” The second is
“what does this record prove?” Keep both answers available during inspection.

## Reference review

- [DuckDB Local UI](https://duckdb.org/2025/03/12/duckdb-ui.html): the attached
  database tree remains near the working surface. Its column explorer makes
  detail contextual. RustFlow keeps one explorer beside one record; a third
  pane would take width away from exact identities. DuckDB's interactive
  engine and notebook protocol are unnecessary here.
- [dbt Docs v2 model page and user feedback](https://github.com/dbt-labs/dbt/discussions/13080):
  the resource pane, prominent identity and grouped details help orientation.
  Users reported losing their place when switching filters, and problems
  hosting server-dependent docs. Editing our search never issues a request.
  Submit to replace the results; section jumps and returning focus are local.
  Index ranges cannot establish entity totals. A lineage edge is a claim with
  provenance, so the inspector retains evidence and explicit traversal rather
  than drawing a complete-looking graph from partial data.

## Adding a view

1. Validate the bounded projection in `source.js` before rendering. Keep
   generation, digest, kind and identity checks at this boundary. Use relative
   same-origin resources under the exported directory. No router rewrites,
   external fonts, CDN, service worker or runtime package installation.
2. Add a small renderer in `catalog.js` beside the related evidence. Use
   `field`, `list` and text nodes. Distinguish unknown, scoped absence and
   confirmed evidence. Name the exact subject and include limits alongside
   the evidence. Never interpret a metadata string as markup or a URL.
3. Use `h3` for a group, `h4` for its subdivisions. The section picker derives
   its choices from rendered headings outside disclosures. Use native
   [details and summary](https://developer.mozilla.org/en-US/docs/Web/HTML/Reference/Elements/details)
   for optional pins. Keep material qualifications visible. No new route or
   parallel navigation registry is needed.
4. Reuse the palette and spacing in `catalog.css`. Preserve keyboard order,
   focus visibility and [320 CSS pixel reflow](https://www.w3.org/WAI/WCAG22/Understanding/reflow.html).
   Exercise a long ID, a missing value and a rejected page in Chromium.
   Verify the request trace with `browser_test.py` and the affected native
   export journey. Refresh the gallery when visible behavior changes.

The four frontend files are embedded by the native publisher. Publish to a
fresh directory when changing them; never patch a retained export in place.
Keep the per-file frontend budget separate from sealed data limits. Add a new
module only when its ownership warrants changing the publisher, installer and
detached request allowlists together.
