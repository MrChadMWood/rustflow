// StaticSource: the Source interface over a published static export.
// Only this module knows the on-disk layout (catalog-v1.json root pointer,
// content-addressed generations/<gen>/pages/<sha256>.json files). Every file
// is size- and SHA-256-verified, bound to the pinned generation and
// validated before any view sees it.
import { deriveLineage, deriveRollup, deriveSearch, rankSearch } from "./derive.ts";
import { SourceError, type Derived, type ReadTrace, type Source } from "./source.ts";
import { checkRecord, checkRoot } from "./validate.ts";
import { contentRef, readVerified, ROOT_LIMIT } from "./verify.ts";
import type { ContentRef, Cursor, ExportRoot, IdIndexRow, LineageGraph, Page, Ref, Resource, SearchDoc } from "./types.ts";

export const ROOT_FILE = "catalog-v1.json";
/** Collections up to this size may be read whole to derive missing indexes in the client. */
export const CLIENT_DERIVE_MAX = 5000;

interface Envelope { schema: string; generation: string; kind: string; [k: string]: unknown }

export class StaticSource implements Source {
  readonly kind = "static" as const;
  private base: URL;
  private rootPromise: Promise<ExportRoot> | null = null;
  private generation = "";
  private cache = new Map<string, Promise<Envelope>>();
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
      const { value, bytes } = await readVerified(new URL(ROOT_FILE, this.base), null, ROOT_LIMIT);
      this.trace.push({ path: ROOT_FILE, bytes, ms: performance.now() - t0, cached: false });
      const { generation, root } = checkRoot(value);
      this.generation = generation;
      return Object.freeze(root);
    })());
  }

  private async file(cursor: Cursor, kind: "resource" | "page" | "derived"): Promise<Envelope> {
    await this.root();
    if (typeof cursor === "string" || !contentRef(cursor, this.generation)) {
      throw new SourceError("MALFORMED", "An export reference is not a content reference of the pinned generation.");
    }
    const ref = cursor as ContentRef;
    let p = this.cache.get(ref.sha256);
    if (!p) {
      p = (async () => {
        const t0 = performance.now();
        const { value, bytes } = await readVerified(new URL(ref.path, this.base), ref, ref.size);
        this.trace.push({ path: ref.path, bytes, ms: performance.now() - t0, cached: false });
        const env = value as Envelope;
        if (!env || typeof env !== "object" || env.schema !== "rustflow.read/1" || env.generation !== this.generation) {
          throw new SourceError("GENERATION", "An export file belongs to another generation or schema; the export changed during this session. Reload to read the current generation.");
        }
        return env;
      })();
      this.cache.set(ref.sha256, p);
      p.catch(() => this.cache.delete(ref.sha256));
    }
    const env = await p;
    if (env.kind !== kind) throw new SourceError("MALFORMED", `Expected a ${kind} file.`);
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
    const root = await this.root();
    const collection = INDEX_OF[ref.type];
    const ranges = collection && root.derived.id_index?.[collection];
    if (!ranges) return null;
    // Index keys are unique: the native ID (an invocation's task), then
    // "/"-joined qualifiers (deployment, ...). Every key of one native ID
    // lies in [id, id + "/\uffff"]; rows are then matched on the full ref.
    const id = ref.type === "invocation" ? ref.task ?? "" : ref.id ?? "";
    const lo = id, hi = id + "/\uffff";
    const visit = async (ranges: { first: string; last: string; ref: Cursor }[], depth: number): Promise<T | null> => {
      for (const range of ranges.filter(r => r.first <= hi && r.last >= lo)) {
        const env = await this.file(range.ref, "derived");
        // A large collection adds one level of range files above the leaves.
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
  asset: "assets", task: "tasks", run: "runs", invocation: "invocations", worker: "workers", deployment: "deployments",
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
