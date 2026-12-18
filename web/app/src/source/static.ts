// StaticSource: the Source interface over a published static export.
// Only this module knows the on-disk layout (catalog-v1.json root pointer,
// gzip packs at generations/<gen>/packs/<sha256>.json.gz holding bodies).
// Every pack is size- and SHA-256-verified, bound to the pinned generation
// and validated before any view sees one of its bodies; same-pack cursors
// are resolved to absolute ones, so views never see the layout.
import { deriveLineage, deriveRollup, deriveSearch, rankSearch } from "./derive.ts";
import { SourceError, type Derived, type ReadTrace, type Source } from "./source.ts";
import { checkRecord, checkRoot } from "./validate.ts";
import { contentRef, packPath, readPack, readRoot, samePackRef } from "./verify.ts";
import type { ContentRef, Cursor, ExportRoot, IdIndexRow, Invocation, LineageGraph, Page, Ref, Resource, SearchDoc } from "./types.ts";

export const ROOT_FILE = "catalog-v1.json";
/** Collections up to this size may be read whole to derive missing indexes in the client. */
export const CLIENT_DERIVE_MAX = 5000;
/** Parsed packs kept in memory (each at most 2 MiB of JSON). */
export const PACK_CACHE = 48;
/** Pages of a run's invocations relation scanned for one invocation when
 *  the run lists no page ranges or the ref names no revision. */
const INVOCATION_PAGES = 50;

interface Envelope { schema: string; generation: string; kind: string; [k: string]: unknown }

/** Replace every same-pack cursor ({body: n}) with the absolute cursor of `pack`. */
function resolveCursors(v: unknown, pack: string, size: number, count: number, depth = 0): unknown {
  if (depth > 64) throw new SourceError("MALFORMED", "An export body is nested too deeply.");
  if (Array.isArray(v)) {
    for (let i = 0; i < v.length; i++) v[i] = resolveCursors(v[i], pack, size, count, depth + 1);
    return v;
  }
  if (!v || typeof v !== "object") return v;
  if (samePackRef(v)) {
    if (v.body >= count) throw new SourceError("MALFORMED", "A cursor names a body its pack does not hold.");
    return { pack, size, body: v.body };
  }
  const o = v as Record<string, unknown>;
  for (const k of Object.keys(o)) o[k] = resolveCursors(o[k], pack, size, count, depth + 1);
  return o;
}

export class StaticSource implements Source {
  readonly kind = "static" as const;
  private base: URL;
  private rootPromise: Promise<ExportRoot> | null = null;
  private generation = "";
  /** Insertion-ordered LRU of parsed, verified packs by SHA-256. */
  private packs = new Map<string, Promise<Envelope[]>>();
  private trace: ReadTrace[] = [];
  private searchDocs: Promise<Derived<SearchDoc[]>> | null = null;
  private lineageP: Promise<Derived<LineageGraph>> | null = null;
  private rollups = new Map<string, Promise<Derived<unknown[]>>>();

  constructor(base: URL) {
    this.base = base;
  }

  root(): Promise<ExportRoot> {
    return (this.rootPromise ??= (async () => {
      const t0 = performance.now();
      const { value, bytes } = await readRoot(new URL(ROOT_FILE, this.base));
      this.trace.push({ path: ROOT_FILE, bytes, ms: performance.now() - t0, cached: false });
      const { generation, root } = checkRoot(value);
      this.generation = generation;
      return Object.freeze(root);
    })());
  }

  private loadPack(ref: ContentRef): Promise<Envelope[]> {
    let p = this.packs.get(ref.pack);
    if (p) {
      // Most recently used last.
      this.packs.delete(ref.pack);
      this.packs.set(ref.pack, p);
      return p;
    }
    p = (async () => {
      const t0 = performance.now();
      const path = packPath(this.generation, ref.pack);
      const { value, stored } = await readPack(new URL(path, this.base), ref.pack, ref.size);
      this.trace.push({ path, bytes: stored, ms: performance.now() - t0, cached: false });
      const pack = value as Envelope;
      if (!pack || typeof pack !== "object" || pack.schema !== "rustflow.read/2" || pack.generation !== this.generation) {
        throw new SourceError("GENERATION", "An export file belongs to another generation or schema; the export changed during this session. Reload to read the current generation.");
      }
      const bodies = pack.bodies;
      if (pack.kind !== "pack" || !Array.isArray(bodies)) throw new SourceError("MALFORMED", "Malformed export pack.");
      for (const body of bodies as Envelope[]) {
        if (!body || typeof body !== "object" || body.schema !== "rustflow.read/2" || body.generation !== this.generation) {
          throw new SourceError("GENERATION", "An export body belongs to another generation or schema.");
        }
      }
      return resolveCursors(bodies, ref.pack, ref.size, bodies.length) as Envelope[];
    })();
    this.packs.set(ref.pack, p);
    p.catch(() => this.packs.delete(ref.pack));
    while (this.packs.size > PACK_CACHE) this.packs.delete(this.packs.keys().next().value!);
    return p;
  }

  private async file(cursor: Cursor, kind: "resource" | "page" | "derived"): Promise<Envelope> {
    await this.root();
    if (typeof cursor === "string" || !contentRef(cursor)) {
      throw new SourceError("MALFORMED", "An export reference is not a pack cursor of the pinned generation.");
    }
    const bodies = await this.loadPack(cursor);
    const env = bodies[cursor.body];
    if (!env) throw new SourceError("MALFORMED", "A cursor names a body its pack does not hold.");
    if (env.kind !== kind) throw new SourceError("MALFORMED", `Expected a ${kind} body.`);
    return env;
  }

  private async page<T>(cursor: Cursor, where: string): Promise<Page<T>> {
    const env = await this.file(cursor, "page");
    const pg = env.page as Page<T>["page"] | undefined;
    if (!Array.isArray(env.data) || !pg || !Number.isSafeInteger(pg.total) || !Number.isSafeInteger(pg.number)) {
      throw new SourceError("MALFORMED", `Malformed page (${where}).`);
    }
    for (const row of env.data) checkRecord(row, where);
    return env as unknown as Page<T>;
  }

  async list<T extends Resource>(collection: string, opts?: { cursor?: Cursor }): Promise<Page<T> | null> {
    const root = await this.root();
    const listing = root.collections[collection];
    if (!listing) return null;
    const p = await this.page<T>(opts?.cursor ?? listing.first, collection);
    if (p.collection !== collection) throw new SourceError("MALFORMED", `Page does not belong to ${collection}.`);
    return p;
  }

  async listAll<T extends Resource>(collection: string, max: number) {
    let p = await this.list<T>(collection);
    if (!p) return null;
    const rows: T[] = [];
    for (;;) {
      rows.push(...p.data);
      if (!p.page.next || rows.length >= max) break;
      p = (await this.list<T>(collection, { cursor: p.page.next }))!;
    }
    return { rows: rows.slice(0, max), total: p.page.total, complete: rows.length >= p.page.total };
  }

  async related<T>(resource: Resource, relation: string, opts?: { cursor?: Cursor }): Promise<Page<T> | null> {
    const first = resource.links?.[relation];
    if (!first) return null;
    const p = await this.page<T>(opts?.cursor ?? first, relation);
    if (p.relation !== relation) throw new SourceError("MALFORMED", `Page does not belong to relation ${relation}.`);
    return p;
  }

  async relatedAll<T>(resource: Resource, relation: string, max: number) {
    let p = await this.related<T>(resource, relation);
    if (!p) return null;
    const rows: T[] = [];
    for (;;) {
      rows.push(...p.data);
      if (!p.page.next || rows.length >= max) break;
      p = (await this.related<T>(resource, relation, { cursor: p.page.next }))!;
    }
    return { rows: rows.slice(0, max), total: p.page.total, complete: rows.length >= p.page.total };
  }

  async get<T extends Resource>(ref: Ref): Promise<T | null> {
    if (ref.type === "invocation") return (await this.invocation(ref)) as T | null;
    const root = await this.root();
    const collection = INDEX_OF[ref.type];
    const ranges = collection && root.derived.id_index?.[collection];
    if (!ranges) return null;
    // Index keys are unique: the native ID, then "/"-joined qualifiers
    // (deployment, ...). Every key of one native ID lies in
    // [id, id + "/\uffff"]; rows are then matched on the full ref.
    const id = ref.id ?? "";
    const lo = id, hi = id + "/\uffff";
    const visit = async (ranges: { first: string; last: string; ref: Cursor }[], depth: number): Promise<T | null> => {
      for (const range of ranges.filter(r => r.first <= hi && r.last >= lo)) {
        const env = await this.file(range.ref, "derived");
        // A large collection adds one level of range bodies above the leaves.
        if (env.name === "id_index_ranges" && Array.isArray(env.data) && depth === 0) {
          const hit = await visit(env.data as { first: string; last: string; ref: Cursor }[], 1);
          if (hit) return hit;
          continue;
        }
        if (env.name !== "id_index" || !Array.isArray(env.data)) throw new SourceError("MALFORMED", "Malformed ID index.");
        for (const row of env.data as IdIndexRow[]) {
          if (!matches(row.ref, ref)) continue;
          const res = await this.file(row.resource, "resource");
          const data = res.data as T;
          checkRecord(data, ref.type, ref.type);
          return data;
        }
      }
      return null;
    };
    return visit(ranges, 0);
  }

  /** An invocation is addressed through its run: the run index, then the
   *  run's `invocations` relation (bounded). */
  private async invocation(ref: Ref): Promise<Invocation | null> {
    if (!ref.run) return null;
    const run = await this.get<Resource>(ref.deployment ? { type: "run", id: ref.run, deployment: ref.deployment } : { type: "run", id: ref.run });
    if (!run) return null;
    // A run of several pages lists each page's (revision, task) range, in
    // the relation's order; without a revision the task's pages are scanned.
    type Key = { revision: string; task: string };
    type Range = { first: Key; last: Key; ref: Cursor };
    const ranges = await this.derived<Range[]>(run.links?.invocation_pages, "invocation_pages");
    let start: Cursor | undefined;
    if (ranges && Array.isArray(ranges) && ref.revision && ref.task) {
      const at = (k: Key) => [k.revision, k.task] as const;
      const want = [ref.revision, ref.task] as const;
      const le = (a: readonly [string, string], b: readonly [string, string]) => a[0] < b[0] || (a[0] === b[0] && a[1] <= b[1]);
      const hit = ranges.find(r => le(at(r.first), want) && le(want, at(r.last)));
      if (!hit) return null;
      start = hit.ref;
    }
    let p = await this.related<Invocation>(run, "invocations", start ? { cursor: start } : undefined);
    for (let n = 0; p && n < (start ? 1 : INVOCATION_PAGES); n++) {
      for (const row of p.data) {
        if (row && row.type === "invocation" && matches({ type: "invocation", deployment: row.deployment?.id, run: row.run?.id, revision: row.revision, task: row.task }, ref)) {
          checkRecord(row, "invocation", "invocation");
          return row;
        }
      }
      if (!p.page.next) break;
      p = await this.related<Invocation>(run, "invocations", { cursor: p.page.next });
    }
    return null;
  }

  search(text: string, opts?: { types?: string[]; limit?: number }): Promise<Derived<SearchDoc[]>> {
    return (async () => {
      const root = await this.root();
      const s = root.derived.search;
      const q = text.trim().toLowerCase();
      if (s) {
        const len = s.prefix_length ?? 2;
        if (q.length < len) {
          return { origin: "exported" as const, data: [], reason: `Type at least ${len} characters to search the exported index.` };
        }
        // Longest shard prefix that starts the query (large prefixes are refined).
        let shard: (typeof s.shards)[number] | null = null;
        for (const x of s.shards) if (q.startsWith(x.prefix) && (!shard || x.prefix.length > shard.prefix.length)) shard = x;
        const refinedBeyond = s.shards.some(x => x.prefix.length > q.length && x.prefix.startsWith(q));
        if (!shard) {
          return { origin: "exported" as const, data: [], reason: refinedBeyond ? "Many names start with this; type another character." : undefined };
        }
        if (refinedBeyond && shard.prefix === q) {
          // Only names exactly equal to the query live in this shard; longer
          // names are in refined shards and need one more character.
          const env = await this.file(shard.ref, "derived");
          return { origin: "exported" as const, data: rankSearch(env.data as SearchDoc[], q, opts), reason: "Many names start with this; type another character to see them." };
        }
        const env = await this.file(shard.ref, "derived");
        const docs = env.data as SearchDoc[];
        return { origin: "exported" as const, data: rankSearch(docs, q, opts) };
      }
      this.searchDocs ??= deriveSearch(this, CLIENT_DERIVE_MAX);
      const d = await this.searchDocs;
      return { ...d, data: rankSearch(d.data, q, opts) };
    })();
  }

  lineage(): Promise<Derived<LineageGraph>> {
    return (this.lineageP ??= (async () => {
      const root = await this.root();
      if (root.derived.lineage) {
        const nodes: LineageGraph["nodes"] = [], edges: LineageGraph["edges"] = [];
        let cursor: Cursor | null = root.derived.lineage.first;
        while (cursor) {
          const env = await this.file(cursor, "derived");
          for (const seg of env.data as LineageGraph[]) {
            nodes.push(...seg.nodes);
            for (const e of seg.edges) { checkRecord(e, "lineage_edge", "lineage_edge"); edges.push(e); }
          }
          cursor = (env.page as { next: Cursor | null } | undefined)?.next ?? null;
        }
        return { origin: "exported" as const, data: { nodes, edges } };
      }
      return deriveLineage(this, CLIENT_DERIVE_MAX);
    })());
  }

  rollup<T>(name: string, opts?: { maxRows?: number }): Promise<Derived<T[]>> {
    const max = opts?.maxRows ?? Infinity;
    const key = name + "|" + max;
    let p = this.rollups.get(key);
    if (!p) {
      p = (async () => {
        const root = await this.root();
        const listing = root.derived.rollups?.[name];
        if (listing) {
          const rows: unknown[] = [];
          let cursor: Cursor | null = listing.first;
          while (cursor && rows.length < max) {
            const env = await this.file(cursor, "derived");
            if (env.name !== name || !Array.isArray(env.data)) throw new SourceError("MALFORMED", `Malformed rollup ${name}.`);
            for (const r of env.data) checkRecord(r, name);
            rows.push(...env.data);
            cursor = (env.page as { next: Cursor | null } | undefined)?.next ?? null;
          }
          return { origin: "exported" as const, data: rows, complete: cursor == null };
        }
        return deriveRollup(this, name, CLIENT_DERIVE_MAX);
      })();
      this.rollups.set(key, p);
    }
    return p as Promise<Derived<T[]>>;
  }

  async derived<T>(cursor: Cursor | null | undefined, name: string): Promise<T | null> {
    if (!cursor) return null;
    const env = await this.file(cursor, "derived");
    if (env.name !== name || !env.data || typeof env.data !== "object") throw new SourceError("MALFORMED", `Malformed derived file ${name}.`);
    return env.data as T;
  }

  requests(): ReadTrace[] {
    return this.trace.slice();
  }
}

const INDEX_OF: Record<string, string> = {
  asset: "assets", task: "tasks", run: "runs", worker: "workers", deployment: "deployments",
  recovery_hold: "recovery_holds", automation: "automations", backfill: "backfills",
};

function matches(row: Ref, want: Ref): boolean {
  if (row.type !== want.type) return false;
  if (want.type === "invocation") {
    return row.task === want.task && row.run === want.run && (!want.deployment || row.deployment === want.deployment)
      && (!want.revision || row.revision === want.revision);
  }
  return row.id === want.id && (!want.deployment || row.deployment === want.deployment);
}
