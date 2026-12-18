/* RustFlow web app prototype — step 3 of 3: the data-access layer.
 *
 * Views depend only on the Source interface below. They never build file
 * paths, never read RF_FILES and never know whether answers come from a
 * static export or a server.
 *
 *   interface Source {
 *     root()                                   -> export descriptor (cut, generation, coverage)
 *     list(collection, {cursor})               -> Page {data[], page{next,total}}
 *     all(collection)                          -> every item (pages followed; bounded)
 *     get(type, id)                            -> resource
 *     related(type, id, relation, {cursor})    -> Page
 *     relatedAll(type, id, relation)           -> items
 *     search(text, {types, limit})             -> hits   (derived index or server query)
 *     lineage()                                -> {nodes, edges} adjacency (derived)
 *     rollup(name)                             -> derived metric rows
 *     requests()                               -> trace of reads (for the Export page)
 *   }
 *
 * StaticSource maps each call to a pre-rendered file. A future HttpSource
 * maps the same calls to GET /v1/… with identical response bodies, so
 * switching is a one-line change in app.js.
 */
(function () {
  "use strict";
  const COLL = {asset: "assets", task: "tasks", run: "runs", attempt: "attempts", worker: "workers",
    materialization: "materializations", check_result: "check_results", recovery_hold: "recovery_holds", automation: "automations"};
  const key = id => id.replace(/[^A-Za-z0-9._-]/g, c => "~" + c.charCodeAt(0).toString(16).padStart(2, "0"));

  function StaticSource(read) {
    const trace = [];
    const cache = new Map();
    // `read(path)` is fetch(path).then(json) in production; the prototype
    // reads the in-memory export. Responses are immutable per generation,
    // so caching by path is always safe.
    const get = async path => {
      if (cache.has(path)) return cache.get(path);
      trace.push(path);
      const body = await read(path);
      if (!body || body.schema !== "rustflow.read/1") throw new Error("Unsupported or missing export page: " + path);
      cache.set(path, body);
      return body;
    };
    let rootP;
    const root = () => rootP || (rootP = get("export.json"));
    const pageAt = async (first, cursor) => get(cursor || first);
    return {
      kind: "static",
      root,
      async list(collection, opt) { const r = await root(); return pageAt(r.collections[collection].first, opt && opt.cursor); },
      async all(collection, max) {
        const out = []; let p = await this.list(collection);
        for (;;) { out.push(...p.data); if (!p.page.next || (max && out.length >= max)) break; p = await this.list(collection, {cursor: p.page.next}); }
        return out;
      },
      async get(type, id) { return (await get(`resources/${type}/${key(id)}.json`)).data; },
      async related(type, id, rel, opt) { return pageAt(`relations/${type}/${key(id)}/${rel}/page-0001.json`, opt && opt.cursor); },
      async relatedAll(type, id, rel) {
        const out = []; let p = await this.related(type, id, rel);
        for (;;) { out.push(...p.data); if (!p.page.next) break; p = await this.related(type, id, rel, {cursor: p.page.next}); }
        return out;
      },
      async search(text, opt) {
        const idx = await get((await root()).derived.search);
        const q = text.trim().toLowerCase();
        const types = opt && opt.types;
        const score = d => {
          const t = d.title.toLowerCase();
          if (!q) return 1;
          if (t === q) return 100; if (t.startsWith(q)) return 60; const i = t.indexOf(q); if (i >= 0) return 40 - i / 10;
          // subsequence (fuzzy) match
          let j = 0; for (const ch of t) if (ch === q[j]) j++; return j === q.length ? 10 : 0;
        };
        return idx.docs.filter(d => !types || types.includes(d.type)).map(d => [score(d), d]).filter(x => x[0] > 0)
          .sort((a, b) => b[0] - a[0]).slice(0, (opt && opt.limit) || 30).map(x => x[1]);
      },
      async lineage() { return get((await root()).derived.lineage); },
      async rollup(name) { return (await get((await root()).derived[name])).data; },
      requests: () => trace.slice(),
      collectionOf: type => COLL[type]
    };
  }

  /* Sketch only — not used by the prototype. Same interface, same bodies.
  function HttpSource(base, token) {
    const get = p => fetch(new URL(p, base), {headers: {authorization: "Bearer " + token}}).then(r => r.json());
    return { root: () => get("v1/export"), list: (c, o) => get(`v1/${c}${o && o.cursor ? "?cursor=" + o.cursor : ""}`), … };
  }
  */

  window.RF_SOURCE = StaticSource(path => Promise.resolve(window.RF_FILES[path]));
})();
