// Writes a rustflow.read/1 static export in the publisher's on-disk layout:
//   catalog-v1.json                                  root pointer (mutable alias)
//   generations/<gen>/root.json                      sealed copy of the root
//   generations/<gen>/pages/<sha256>.json            every other file, content-addressed
// Every reference is {path, sha256, size} over the exact written bytes, and
// pages are sealed back to front so each `next` is a content reference.
import { createHash } from "node:crypto";
import { mkdirSync, writeFileSync, renameSync, rmSync, existsSync } from "node:fs";
import { join } from "node:path";

export interface ContentRef { path: string; sha256: string; size: number }
type Json = unknown;

export const READ_SCHEMA = "rustflow.read/1";
const PAGE_TARGET_BYTES = 192 * 1024;
/** Per-file bound shared with the static reader (web/app/src/source/static.ts). */
export const MAX_FILE_BYTES = 512 * 1024;

export class ExportWriter {
  readonly generation: string;
  readonly dir: string;
  private pagesDir: string;
  files = 0;
  bytes = 0;
  maxFile = 0;

  constructor(dir: string, generation: string) {
    if (!/^[a-z0-9-]{1,48}$/.test(generation)) throw new Error("invalid generation");
    this.dir = dir;
    this.generation = generation;
    if (existsSync(dir)) rmSync(dir, { recursive: true, force: true });
    this.pagesDir = join(dir, "generations", generation, "pages");
    mkdirSync(this.pagesDir, { recursive: true });
  }

  seal(body: Record<string, Json>): ContentRef {
    const full = { schema: READ_SCHEMA, generation: this.generation, ...body };
    const bytes = Buffer.from(JSON.stringify(full));
    if (bytes.length > MAX_FILE_BYTES) throw new Error(`file exceeds ${MAX_FILE_BYTES} bytes: ${String(body.kind)} ${bytes.length}`);
    const sha256 = createHash("sha256").update(bytes).digest("hex");
    const path = `generations/${this.generation}/pages/${sha256}.json`;
    writeFileSync(join(this.pagesDir, `${sha256}.json`), bytes);
    this.files++;
    this.bytes += bytes.length;
    this.maxFile = Math.max(this.maxFile, bytes.length);
    return { path, sha256, size: bytes.length };
  }

  resource(data: Json): ContentRef {
    return this.seal({ kind: "resource", data });
  }

  /** Seal rows as a page chain; returns {first, total}. An empty listing is one empty page. */
  paged(head: Record<string, Json>, rows: Json[], size: number, kind: "page" | "derived" = "page"): { first: ContentRef; total: number } {
    // At most `size` rows and about PAGE_TARGET_BYTES per page, so pages of
    // large resources stay within the reader's per-file limit.
    const chunks: Json[][] = [];
    let cur: Json[] = [], bytes = 0;
    for (const r of rows) {
      const b = JSON.stringify(r).length;
      if (cur.length && (cur.length >= size || bytes + b > PAGE_TARGET_BYTES)) { chunks.push(cur); cur = []; bytes = 0; }
      cur.push(r); bytes += b;
    }
    if (cur.length) chunks.push(cur);
    if (!chunks.length) chunks.push([]);
    let next: ContentRef | null = null;
    for (let n = chunks.length - 1; n >= 0; n--) {
      next = this.seal({ ...head, kind, data: chunks[n], page: { number: n + 1, size, count: chunks[n].length, total: rows.length, next } });
    }
    return { first: next!, total: rows.length };
  }

  relation(subject: Json, relation: string, rows: Json[], size = 200): ContentRef {
    return this.paged({ subject, relation }, rows, size).first;
  }

  derived(name: string, derivedFrom: Json, data: Json, extra: Record<string, Json> = {}): ContentRef {
    return this.seal({ kind: "derived", name, derived_from: derivedFrom, ...extra, data });
  }

  /** Derived ID index: rows sorted by key; equal keys never straddle shards. */
  idIndex(collection: string, rows: { key: string; ref: Json; resource: ContentRef }[], shardRows: number) {
    rows.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
    const shards: typeof rows[] = [];
    for (const row of rows) {
      const last = shards[shards.length - 1];
      if (last && (last.length < shardRows || last[last.length - 1].key === row.key)) last.push(row);
      else shards.push([row]);
    }
    return shards.map(shard => ({
      first: shard[0].key,
      last: shard[shard.length - 1].key,
      ref: this.seal({ kind: "derived", name: "id_index", collection, derived_from: { collection }, data: shard }),
    }));
  }

  finish(root: Record<string, Json>): void {
    const body = Buffer.from(JSON.stringify({ schema: READ_SCHEMA, generation: this.generation, kind: "resource", data: root }));
    writeFileSync(join(this.dir, "generations", this.generation, "root.json"), body);
    // Publish the root last, by rename, as the native publisher does.
    writeFileSync(join(this.dir, "catalog-v1.json.tmp"), body);
    renameSync(join(this.dir, "catalog-v1.json.tmp"), join(this.dir, "catalog-v1.json"));
  }
}

export const iso = (ms: number | null | undefined): string | null => (ms == null ? null : new Date(Math.round(ms)).toISOString());
