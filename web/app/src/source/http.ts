// HttpSource: documented stub for the deferred live mode (design §7).
//
// A future read API serves exactly the bodies a static export packs:
//   root()                         GET /v1/export
//   list(c, {cursor})              GET /v1/<collection>[?cursor=<token>]
//   get({type, id, deployment})    GET /v1/<collection>/<id>[?deployment=<incarnation>]
//   get(invocation ref)            GET /v1/invocations/<run>/<revision>/<task>?deployment=<incarnation>
//                                  (statically: the row of the run's invocations relation)
//   related(r, rel, {cursor})      GET <r.links[rel]> (an opaque token or URL), then ?cursor=<token>
//   search(q, {types, limit})      GET /v1/search?q=&types=&limit=
//   lineage()                      GET /v1/lineage
//   rollup(name)                   GET /v1/rollups/<name>
//   derived(cursor, name)          GET <cursor> (for example an asset summary)
// Cursors are opaque strings there; static pack cursors ({pack, size, body})
// never are, and only StaticSource knows the pack layout.
// Authentication, authorization and any mutation surface are new work and
// are not part of this static-only release, so this class refuses to run.
import { SourceError, type Derived, type ReadTrace, type Source } from "./source.ts";
import type { ExportRoot, LineageGraph, Page, Resource, SearchDoc } from "./types.ts";

export class HttpSource implements Source {
  readonly kind = "http" as const;
  private refuse(): never {
    throw new SourceError("UNSUPPORTED", "The live read API is not part of this release; publish a static export instead.");
  }
  root(): Promise<ExportRoot> { return this.refuse(); }
  list<T extends Resource>(): Promise<Page<T> | null> { return this.refuse(); }
  listAll<T extends Resource>(): Promise<{ rows: T[]; total: number; complete: boolean } | null> { return this.refuse(); }
  get<T extends Resource>(): Promise<T | null> { return this.refuse(); }
  related<T>(): Promise<Page<T> | null> { return this.refuse(); }
  relatedAll<T>(): Promise<{ rows: T[]; total: number; complete: boolean } | null> { return this.refuse(); }
  search(): Promise<Derived<SearchDoc[]>> { return this.refuse(); }
  lineage(): Promise<Derived<LineageGraph>> { return this.refuse(); }
  rollup<T>(): Promise<Derived<T[]>> { return this.refuse(); }
  derived<T>(): Promise<T | null> { return this.refuse(); }
  requests(): ReadTrace[] { return []; }
}
