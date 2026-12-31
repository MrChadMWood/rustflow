// Hash routes so any static host works without rewrite rules. Every entity,
// tab, filter, graph focus and selected attempt is in the URL; Back works.
import { useEffect, useState } from "preact/hooks";
import type { Ref } from "../source/types.ts";

export interface Route { path: string[]; params: URLSearchParams }

export function parseHash(hash: string): Route {
  const raw = hash.replace(/^#\/?/, "");
  const [p, q = ""] = raw.split("?", 2);
  const path = p.split("/").filter(Boolean).map(s => { try { return decodeURIComponent(s); } catch { return s; } });
  return { path, params: new URLSearchParams(q) };
}

export function useRoute(): Route {
  const [route, setRoute] = useState(() => parseHash(location.hash));
  useEffect(() => {
    const on = () => setRoute(parseHash(location.hash));
    addEventListener("hashchange", on);
    return () => removeEventListener("hashchange", on);
  }, []);
  return route;
}

const enc = encodeURIComponent;
const qs = (p: Record<string, string | null | undefined>) => {
  const s = new URLSearchParams();
  for (const [k, v] of Object.entries(p)) if (v != null && v !== "") s.set(k, v);
  const t = s.toString();
  return t ? "?" + t : "";
};

/** URL encoding of a typed ref for graph focus; only the app's own URLs are parsed. */
export function refParam(r: Ref): string {
  if (r.type === "invocation") return ["task", r.task ?? "", r.deployment ?? ""].map(enc).join("~");
  return [r.type, r.id ?? "", r.deployment ?? ""].map(enc).join("~");
}
export function parseRefParam(s: string | null): Ref | null {
  if (!s) return null;
  const [type, id, dep] = s.split("~").map(x => { try { return decodeURIComponent(x); } catch { return x; } });
  if (!type || !id) return null;
  return dep ? { type, id, deployment: dep } : { type, id };
}

export const href = {
  overview: () => "#/",
  catalog: (p: Record<string, string | null | undefined> = {}) => "#/catalog" + qs(p),
  asset: (id: string, tab?: string, p: Record<string, string | null | undefined> = {}) => `#/assets/${enc(id)}${tab ? "/" + tab : ""}` + qs(p),
  lineage: (p: Record<string, string | null | undefined> = {}) => "#/lineage" + qs(p),
  runs: (p: Record<string, string | null | undefined> = {}) => "#/runs" + qs(p),
  run: (id: string, deployment?: string | null, p: Record<string, string | null | undefined> = {}) => `#/runs/${enc(id)}` + qs({ d: deployment, ...p }),
  task: (id: string, deployment?: string | null) => `#/tasks/${enc(id)}` + qs({ d: deployment }),
  cluster: () => "#/cluster",
  worker: (id: string, deployment?: string | null) => `#/workers/${enc(id)}` + qs({ d: deployment }),
  automation: (p: Record<string, string | null | undefined> = {}) => "#/automation" + qs(p),
  capture: (p: Record<string, string | null | undefined> = {}) => "#/capture" + qs(p),
  recovery: () => "#/recovery",
  exportInfo: () => "#/export",
};

/** Link target of any typed ref, or null when the app has no page for it. */
export function refHref(r: Ref): string | null {
  switch (r.type) {
    case "asset": return href.asset(r.id!);
    case "task": return href.task(r.id!, r.deployment);
    case "invocation": return href.run(r.run!, r.deployment, { task: r.task });
    case "run": return href.run(r.id!, r.deployment);
    case "worker": return href.worker(r.id!, r.deployment);
    case "attempt": return null;
    case "recovery_hold": return href.recovery();
    case "automation": return href.automation({ a: r.id });
    case "job": return href.runs({ job: r.id });
    case "backfill": return href.automation({ tab: "backfills" });
    case "source": return href.capture({ s: r.id });
    case "consumer": return href.capture({ tab: "consumers", c: r.id });
    case "lineage_import": return href.capture({ tab: "imports", i: r.id });
    default: return null;
  }
}
