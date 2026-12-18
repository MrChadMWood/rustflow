// Trust boundary of the static reader: GET-only same-origin reads, a byte
// bound before decoding and parsing, SHA-256 and size verification of every
// content-addressed pack, and one pinned generation.
// The root is the publisher's pointer, trusted as such, not a signature.
import { SourceError } from "./source.ts";
import type { ContentRef } from "./types.ts";

/** Per-body bound (uncompressed JSON). */
export const FILE_LIMIT = 512 * 1024;
/** Per-pack bound (uncompressed JSON). Matches MAX_PACK_BYTES in tools/export-writer.ts. */
export const PACK_LIMIT = 2 * 1024 * 1024;
export const ROOT_LIMIT = 512 * 1024;
/** Stored gzip bytes may exceed the content by framing overhead. */
const GZIP_SLACK = 4096;
const TIMEOUT_MS = 15000;

export const isGeneration = (s: unknown): s is string => typeof s === "string" && /^[a-z0-9-]{1,48}$/.test(s);
const hex64 = (s: unknown): s is string => typeof s === "string" && /^[0-9a-f]{64}$/.test(s);
const isObj = (v: unknown): v is Record<string, unknown> => !!v && typeof v === "object" && !Array.isArray(v);
const index = (v: unknown) => Number.isSafeInteger(v) && (v as number) >= 0;

/** An absolute cursor, exactly {pack, size, body}. */
export function contentRef(v: unknown): v is ContentRef {
  if (!isObj(v)) return false;
  return Object.keys(v).length === 3 && hex64(v.pack) && Number.isSafeInteger(v.size) && (v.size as number) > 0
    && (v.size as number) <= PACK_LIMIT && index(v.body);
}

/** A same-pack cursor, exactly {body}. */
export function samePackRef(v: unknown): v is { body: number } {
  return isObj(v) && Object.keys(v).length === 1 && index(v.body);
}

/** Static path of a pack: known only to the static source. */
export const packPath = (generation: string, sha256: string) => `generations/${generation}/packs/${sha256}.json.gz`;

export async function sha256Hex(bytes: Uint8Array): Promise<string> {
  const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes as BufferSource));
  return Array.from(hash, b => b.toString(16).padStart(2, "0")).join("");
}

async function fetchBounded(url: URL, cap: number, cached: boolean): Promise<Uint8Array> {
  let response: Response;
  try {
    response = await fetch(url, {
      method: "GET", mode: "same-origin", credentials: "omit", redirect: "error",
      cache: cached ? "force-cache" : "no-store", signal: AbortSignal.timeout(TIMEOUT_MS),
    });
  } catch {
    throw new SourceError("UNAVAILABLE", "An export file could not be read.");
  }
  if (response.status !== 200 || !response.body) throw new SourceError("UNAVAILABLE", `Export file unavailable (HTTP ${response.status}).`);
  return readCapped(response.body, cap, "An export file exceeds its byte limit.");
}

async function readCapped(body: ReadableStream<Uint8Array>, cap: number, message: string): Promise<Uint8Array> {
  const buffer = new Uint8Array(cap);
  let used = 0;
  const reader = body.getReader();
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value.length > cap - used) throw new SourceError("TOO_LARGE", message);
      buffer.set(value, used);
      used += value.length;
    }
  } catch (err) {
    void reader.cancel().catch(() => {});
    if (err instanceof SourceError) throw err;
    throw new SourceError("INTEGRITY", "An export pack could not be decompressed.");
  } finally {
    reader.releaseLock();
  }
  return buffer.subarray(0, used);
}

function parse(bytes: Uint8Array): unknown {
  try {
    return JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
  } catch {
    throw new SourceError("MALFORMED", "An export file is not valid UTF-8 JSON.");
  }
}

/** The plain-JSON root pointer, bounded. */
export async function readRoot(url: URL): Promise<{ value: unknown; bytes: number }> {
  const bytes = await fetchBounded(url, ROOT_LIMIT, false);
  return { value: parse(bytes), bytes: bytes.length };
}

/** One pack: the stored gzip bytes (or JSON a host already decoded), bounded,
 *  then exactly `size` bytes of JSON whose SHA-256 is `sha256`. */
export async function readPack(url: URL, sha256: string, size: number): Promise<{ value: unknown; stored: number }> {
  const stored = await fetchBounded(url, size + GZIP_SLACK, true);
  let content = stored;
  if (stored.length >= 2 && stored[0] === 0x1f && stored[1] === 0x8b) {
    const stream = new Blob([stored as BlobPart]).stream().pipeThrough(new DecompressionStream("gzip"));
    content = await readCapped(stream, size, "An export pack decompresses beyond its size.");
  }
  if (content.length !== size) throw new SourceError("INTEGRITY", "An export pack has the wrong size.");
  if ((await sha256Hex(content)) !== sha256) throw new SourceError("INTEGRITY", "An export pack does not match its SHA-256 digest.");
  return { value: parse(content), stored: stored.length };
}
