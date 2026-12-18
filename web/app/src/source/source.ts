// The single data-access interface. Views import only this (and the
// read-model types); they never build file paths and cannot tell whether
// answers come from a static export or a future read API.
import type { Cursor, ExportRoot, LineageGraph, Page, Ref, Resource, SearchDoc } from "./types.ts";

export interface ReadTrace { path: string; bytes: number; ms: number; cached: boolean }

/** Where a derived answer came from. Views show this on the Export page. */
export type DerivedOrigin = "exported" | "client" | "unavailable";

export interface Derived<T> { origin: DerivedOrigin; data: T; reason?: string; complete?: boolean }

export interface Source {
  readonly kind: "static" | "http";
  /** Export descriptor; pins one generation for the whole session. */
  root(): Promise<ExportRoot>;
  /** One page of a canonical collection. Absent collection resolves to null (not exported). */
  list<T extends Resource = Resource>(collection: string, opts?: { cursor?: Cursor }): Promise<Page<T> | null>;
  /** Every row of a collection up to `max` rows (pages followed). `complete` is false when truncated. */
  listAll<T extends Resource = Resource>(collection: string, max: number): Promise<{ rows: T[]; total: number; complete: boolean } | null>;
  /** Point read by typed ref. Resolves null when the export has no such resource. */
  get<T extends Resource = Resource>(ref: Ref): Promise<T | null>;
  /** One page of a relation named in `resource.links`. Null when the export does not carry the relation. */
  related<T = Resource>(resource: Resource, relation: string, opts?: { cursor?: Cursor }): Promise<Page<T> | null>;
  relatedAll<T = Resource>(resource: Resource, relation: string, max: number): Promise<{ rows: T[]; total: number; complete: boolean } | null>;
  /** Ranked hits. Uses the derived search index, or a bounded client index. */
  search(text: string, opts?: { types?: string[]; limit?: number }): Promise<Derived<SearchDoc[]>>;
  /** Lineage adjacency (no layout). */
  lineage(): Promise<Derived<LineageGraph>>;
  /** Derived rollup rows by name (task_daily, run_daily, worker_hourly, asset_status, open_work).
   *  With `maxRows`, reading stops once that many rows are read; `complete` says whether all were. */
  rollup<T>(name: string, opts?: { maxRows?: number }): Promise<Derived<T[]>>;
  /** One derived file named by a resource (for example `asset.summary`); null when absent. */
  derived<T>(cursor: Cursor | null | undefined, name: string): Promise<T | null>;
  /** Files read in this session (for boundedness on the Export page). */
  requests(): ReadTrace[];
}

export class SourceError extends Error {
  readonly code: string;
  constructor(code: string, message: string) {
    super(message);
    this.code = code;
  }
}
