// Writes a rustflow.read/2 static export in the publisher's on-disk layout
// (docs/formats/read-model-v2.md):
//   catalog-v1.json                                   root pointer (mutable alias)
//   generations/<gen>/root.json                       sealed copy of the root
//   generations/<gen>/packs/<sha256>.json.gz          gzip packs of bodies
// Bodies are appended to one open pack in write order. A body refers to
// another through a handle; when the body is written the handle becomes a
// same-pack cursor {body} if the target is in the same pack, otherwise the
// absolute cursor {pack, size, body} of the target's sealed pack. Pages are
// sealed back to front so each `next` names an already written body.
import { createHash } from "node:crypto";
import { mkdirSync, writeFileSync, renameSync, rmSync, existsSync } from "node:fs";
import { join } from "node:path";
import { gzipSync } from "node:zlib";

/** A written body, resolved to a cursor when another body or the root is written. */
export class BodyHandle {
  readonly pack: number;
  readonly body: number;
  constructor(pack: number, body: number) {
    this.pack = pack;
    this.body = body;
  }
}
export type ContentRef = BodyHandle;
type Json = unknown;

export const READ_SCHEMA = "rustflow.read/2";
const PAGE_TARGET_BYTES = 192 * 1024;
/** Per-body bound shared with the static reader (web/app/src/source/verify.ts). */
export const MAX_FILE_BYTES = 512 * 1024;
/** Uncompressed pack target (about 50-80 KB stored, so an entity page of
 *  up to five packs stays within 300 KB) and hard bound (PACK_LIMIT in verify.ts). */
export const PACK_TARGET_BYTES = 512 * 1024;
export const MAX_PACK_BYTES = 2 * 1024 * 1024;

export class ExportWriter {
  readonly generation: string;
  readonly dir: string;
  private packsDir: string;
  /** Sealed packs by sequence number: SHA-256 and size of the uncompressed JSON. */
  private sealed: { sha256: string; size: number }[] = [];
  private open: Buffer[] = [];
  private openBytes = 0;
  private head: Buffer;
  files = 0;
  bytes = 0;
  rawBytes = 0;
  maxFile = 0;
  maxPack = 0;
  bodies = 0;

  constructor(dir: string, generation: string) {
    if (!/^[a-z0-9-]{1,48}$/.test(generation)) throw new Error("invalid generation");
    this.dir = dir;
    this.generation = generation;
    if (existsSync(dir)) rmSync(dir, { recursive: true, force: true });
    this.packsDir = join(dir, "generations", generation, "packs");
    mkdirSync(this.packsDir, { recursive: true });
    this.head = Buffer.from(`{"schema":${JSON.stringify(READ_SCHEMA)},"generation":${JSON.stringify(generation)},"kind":"pack","bodies":[`);
  }

  private get current(): number {
    return this.sealed.length;
  }

  private encode(value: Json, pack: number): Buffer {
    return Buffer.from(JSON.stringify(value, (_k, v) => {
      if (!(v instanceof BodyHandle)) return v;
      if (v.pack === pack) return { body: v.body };
      const sealed = this.sealed[v.pack];
      if (!sealed) throw new Error("a body refers to a body that is not written yet");
      return { pack: sealed.sha256, size: sealed.size, body: v.body };
    }));
  }

  /** Seal the open pack (a section boundary); later bodies start a new pack. */
  boundary(): void {
    if (!this.open.length) return;
    const bytes = Buffer.concat([this.head, ...this.open.flatMap((b, i) => (i ? [Buffer.from(","), b] : [b])), Buffer.from("]}")]);
    if (bytes.length > MAX_PACK_BYTES) throw new Error(`pack exceeds ${MAX_PACK_BYTES} bytes: ${bytes.length}`);
    const sha256 = createHash("sha256").update(bytes).digest("hex");
    const stored = gzipSync(bytes, { level: 6 });
    writeFileSync(join(this.packsDir, `${sha256}.json.gz`), stored);
    this.sealed.push({ sha256, size: bytes.length });
    this.open = [];
    this.openBytes = 0;
    this.files++;
    this.bytes += stored.length;
    this.rawBytes += bytes.length;
    this.maxPack = Math.max(this.maxPack, bytes.length);
  }

  seal(body: Record<string, Json>): BodyHandle {
    const full = { schema: READ_SCHEMA, generation: this.generation, ...body };
    let bytes = this.encode(full, this.current);
    if (this.open.length && this.head.length + this.openBytes + bytes.length + 3 > PACK_TARGET_BYTES) {
      this.boundary();
      bytes = this.encode(full, this.current);
    }
    if (bytes.length > MAX_FILE_BYTES) throw new Error(`body exceeds ${MAX_FILE_BYTES} bytes: ${String(body.kind)} ${bytes.length}`);
    this.open.push(bytes);
    this.openBytes += bytes.length + 1;
    this.maxFile = Math.max(this.maxFile, bytes.length);
    this.bodies++;
    return new BodyHandle(this.current, this.open.length - 1);
  }

  resource(data: Json): BodyHandle {
    return this.seal({ kind: "resource", data });
  }

  /** Seal rows as a page chain; returns {first, total}. An empty listing is one empty page. */
  paged(head: Record<string, Json>, rows: Json[], size: number, kind: "page" | "derived" = "page"): { first: BodyHandle; total: number } {
    // At most `size` rows and about PAGE_TARGET_BYTES per page, so pages of
    // large resources stay within the reader's per-body limit.
    const chunks: Json[][] = [];
    let cur: Json[] = [], bytes = 0;
    for (const r of rows) {
      const b = JSON.stringify(r).length;
      if (cur.length && (cur.length >= size || bytes + b > PAGE_TARGET_BYTES)) { chunks.push(cur); cur = []; bytes = 0; }
      cur.push(r); bytes += b;
    }
    if (cur.length) chunks.push(cur);
    if (!chunks.length) chunks.push([]);
    let next: BodyHandle | null = null;
    for (let n = chunks.length - 1; n >= 0; n--) {
      next = this.seal({ ...head, kind, data: chunks[n], page: { number: n + 1, size, count: chunks[n].length, total: rows.length, next } });
    }
    return { first: next!, total: rows.length };
  }

  relation(subject: Json, relation: string, rows: Json[], size = 200): BodyHandle {
    return this.paged({ subject, relation }, rows, size).first;
  }

  derived(name: string, derivedFrom: Json, data: Json, extra: Record<string, Json> = {}): BodyHandle {
    return this.seal({ kind: "derived", name, derived_from: derivedFrom, ...extra, data });
  }

  /** Derived ID index: rows sorted by key; equal keys never straddle shards.
   *  Each leaf is its own pack, so a lookup transfers one small pack. */
  idIndex(collection: string, rows: { key: string; ref: Json; resource: BodyHandle }[], shardRows: number) {
    rows.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));
    const shards: typeof rows[] = [];
    for (const row of rows) {
      const last = shards[shards.length - 1];
      if (last && (last.length < shardRows || last[last.length - 1].key === row.key)) last.push(row);
      else shards.push([row]);
    }
    const ranges = shards.map(shard => {
      this.boundary();
      const ref = this.seal({ kind: "derived", name: "id_index", collection, derived_from: { collection }, data: shard });
      return { first: shard[0].key, last: shard[shard.length - 1].key, ref };
    });
    this.boundary();
    return ranges;
  }

  finish(root: Record<string, Json>): void {
    this.boundary();
    const body = this.encode({ schema: READ_SCHEMA, generation: this.generation, kind: "resource", data: root }, -1);
    writeFileSync(join(this.dir, "generations", this.generation, "root.json"), body);
    // Publish the root last, by rename, as the native publisher does.
    writeFileSync(join(this.dir, "catalog-v1.json.tmp"), body);
    renameSync(join(this.dir, "catalog-v1.json.tmp"), join(this.dir, "catalog-v1.json"));
  }
}

export const iso = (ms: number | null | undefined): string | null => (ms == null ? null : new Date(Math.round(ms)).toISOString());
