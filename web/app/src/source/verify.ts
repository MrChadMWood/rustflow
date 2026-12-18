// Trust boundary of the static reader, ported from web/catalog/source.js:
// GET-only same-origin reads, a byte bound before parsing, SHA-256 and size
// verification of every content-addressed file, and one pinned generation.
// The root is the publisher's pointer, trusted as such, not a signature.
import { SourceError } from "./source.ts";
import type { ContentRef } from "./types.ts";

/** Per-file bound. Matches MAX_FILE_BYTES in tools/export-writer.ts. */
export const FILE_LIMIT = 512 * 1024;
export const ROOT_LIMIT = 512 * 1024;
const TIMEOUT_MS = 15000;

export const isGeneration = (s: unknown): s is string => typeof s === "string" && /^[a-z0-9-]{1,48}$/.test(s);
const hex64 = (s: unknown): s is string => typeof s === "string" && /^[0-9a-f]{64}$/.test(s);

/** A content reference of the pinned generation, exactly {path, sha256, size}. */
export function contentRef(v: unknown, generation: string): v is ContentRef {
  if (!v || typeof v !== "object" || Array.isArray(v)) return false;
  const r = v as Record<string, unknown>;
  const keys = Object.keys(r);
  return keys.length === 3 && hex64(r.sha256) && Number.isSafeInteger(r.size) && (r.size as number) > 0
    && (r.size as number) <= FILE_LIMIT && r.path === `generations/${generation}/pages/${r.sha256}.json`;
}

export async function sha256Hex(bytes: Uint8Array): Promise<string> {
  const hash = new Uint8Array(await crypto.subtle.digest("SHA-256", bytes as BufferSource));
  return Array.from(hash, b => b.toString(16).padStart(2, "0")).join("");
}

/** Bounded GET. With a ref, the bytes must match its size and SHA-256 exactly. */
export async function readVerified(url: URL, ref: ContentRef | null, cap: number): Promise<{ value: unknown; bytes: number }> {
  const limit = ref ? ref.size : cap;
  let response: Response;
  try {
    response = await fetch(url, {
      method: "GET", mode: "same-origin", credentials: "omit", redirect: "error",
      cache: ref ? "force-cache" : "no-store", signal: AbortSignal.timeout(TIMEOUT_MS),
    });
  } catch {
    throw new SourceError("UNAVAILABLE", "An export file could not be read.");
  }
  if (response.status !== 200 || !response.body) throw new SourceError("UNAVAILABLE", `Export file unavailable (HTTP ${response.status}).`);
  const buffer = new Uint8Array(limit);
  let used = 0;
  const reader = response.body.getReader();
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      if (value.length > limit - used) throw new SourceError("TOO_LARGE", "An export file exceeds its byte limit.");
      buffer.set(value, used);
      used += value.length;
    }
  } catch (err) {
    void reader.cancel().catch(() => {});
    throw err;
  } finally {
    reader.releaseLock();
  }
  const bytes = buffer.subarray(0, used);
  if (ref) {
    if (used !== ref.size) throw new SourceError("INTEGRITY", "An export file has the wrong size.");
    if ((await sha256Hex(bytes)) !== ref.sha256) throw new SourceError("INTEGRITY", "An export file does not match its SHA-256 digest.");
  }
  let value: unknown;
  try {
    value = JSON.parse(new TextDecoder("utf-8", { fatal: true }).decode(bytes));
  } catch {
    throw new SourceError("MALFORMED", "An export file is not valid UTF-8 JSON.");
  }
  return { value, bytes: used };
}
