// Client for the layout Worker with a per-graph-digest cache in memory and
// IndexedDB. Layout is derived presentation state; it is never exported.
import type { LayoutRequest, LayoutResponse } from "../workers/layout.worker.ts";
import { sha256Hex } from "../source/verify.ts";

let worker: Worker | null = null;
let seq = 0;
const pending = new Map<number, (r: LayoutResponse) => void>();
const memory = new Map<string, LayoutResponse>();
const DB = "rustflow-layout", STORE = "layouts";

function getWorker(): Worker {
  if (!worker) {
    worker = new Worker(new URL("../workers/layout.worker.ts", import.meta.url), { type: "module", name: "rustflow-layout" });
    worker.onmessage = (e: MessageEvent<LayoutResponse>) => { pending.get(e.data.id)?.(e.data); pending.delete(e.data.id); };
  }
  return worker;
}

function idb(): Promise<IDBDatabase | null> {
  return new Promise(resolve => {
    try {
      const req = indexedDB.open(DB, 1);
      req.onupgradeneeded = () => req.result.createObjectStore(STORE);
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => resolve(null);
    } catch { resolve(null); }
  });
}
async function idbGet(key: string): Promise<LayoutResponse | null> {
  const db = await idb();
  if (!db) return null;
  return new Promise(resolve => {
    try {
      const r = db.transaction(STORE).objectStore(STORE).get(key);
      r.onsuccess = () => resolve((r.result as LayoutResponse) ?? null);
      r.onerror = () => resolve(null);
    } catch { resolve(null); }
  });
}
async function idbPut(key: string, v: LayoutResponse) {
  const db = await idb();
  try { db?.transaction(STORE, "readwrite").objectStore(STORE).put(v, key); } catch { /* cache is optional */ }
}

export async function layoutGraph(nodes: LayoutRequest["nodes"], edges: LayoutRequest["edges"]): Promise<LayoutResponse & { cached: "memory" | "idb" | null; digest: string }> {
  const sig = JSON.stringify([nodes.map(n => [n.id, n.w, n.h]).sort(), edges.map(e => e.v + ">" + e.w).sort()]);
  const digest = "v1:" + (await sha256Hex(new TextEncoder().encode(sig)));
  const m = memory.get(digest);
  if (m) return { ...m, cached: "memory", digest };
  const stored = await idbGet(digest);
  if (stored) { memory.set(digest, stored); return { ...stored, cached: "idb", digest }; }
  const id = ++seq;
  const res = await new Promise<LayoutResponse>(resolve => { pending.set(id, resolve); getWorker().postMessage({ id, nodes, edges } satisfies LayoutRequest); });
  memory.set(digest, res);
  void idbPut(digest, res);
  return { ...res, cached: null, digest };
}
