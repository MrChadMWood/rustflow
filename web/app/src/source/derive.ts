// Client-side derivation of indexes the export did not ship. Only bounded
// collections are read (CLIENT_DERIVE_MAX rows each). Results are marked
// origin "client" and never replace canonical records. When a needed record
// is not exported or a collection is too large, the result is "unavailable"
// with the reason, never an invented value.
import type { Derived, Source } from "./source.ts";
import type {
  Asset, AssetStatusRow, Attempt, Invocation, LineageEdge, LineageGraph, Materialization, Ref, Run, SearchDoc, Task, Worker,
} from "./types.ts";
import { refKey } from "./types.ts";

async function bounded<T extends { type: string }>(src: Source, collection: string, max: number) {
  const all = await src.listAll<T & { type: string }>(collection, max + 1);
  if (!all) return { rows: [] as T[], state: "absent" as const };
  if (!all.complete || all.total > max) return { rows: [] as T[], state: "too_large" as const };
  return { rows: all.rows as T[], state: "ok" as const };
}

export function rankSearch(docs: SearchDoc[], q: string, opts?: { types?: string[]; limit?: number }): SearchDoc[] {
  const types = opts?.types;
  const score = (d: SearchDoc) => {
    if (!q) return 1;
    const t = d.title.toLowerCase();
    if (t === q) return 100;
    if (t.startsWith(q)) return 60;
    const i = t.indexOf(q);
    if (i >= 0) return 40 - i / 100;
    if (d.terms?.some(x => x.toLowerCase().startsWith(q))) return 30;
    let j = 0;
    for (const ch of t) if (ch === q[j]) j++;
    return j === q.length ? 10 : 0;
  };
  const seen = new Set<string>();
  return docs
    .filter(d => !types || types.includes(d.ref.type))
    .map(d => [score(d), d] as const)
    .filter(x => x[0] > 0)
    .sort((a, b) => b[0] - a[0] || (a[1].title < b[1].title ? -1 : 1))
    .map(x => x[1])
    .filter(d => { const k = refKey(d.ref); if (seen.has(k)) return false; seen.add(k); return true; })
    .slice(0, opts?.limit ?? 40);
}

export async function deriveSearch(src: Source, max: number): Promise<Derived<SearchDoc[]>> {
  const docs: SearchDoc[] = [];
  const skipped: string[] = [];
  const add = async <T extends { type: string }>(c: string, f: (r: T) => SearchDoc | null) => {
    const b = await bounded<T>(src, c, max);
    if (b.state === "too_large") skipped.push(c);
    for (const r of b.rows) { const d = f(r); if (d) docs.push(d); }
  };
  await add<Asset>("assets", a => ({ ref: { type: "asset", id: a.id }, title: a.key ?? a.id, detail: a.key ? "asset" : "asset binding (no key)", terms: (a.key ?? a.id).split(/[._:]/) }));
  await add<Task>("tasks", t => ({ ref: { type: "task", id: t.id }, title: t.id, detail: "task", terms: [] }));
  await add<Worker>("workers", w => ({ ref: { type: "worker", id: w.id, deployment: w.deployment.id }, title: w.logical_id ?? w.id, detail: "worker", terms: [w.id] }));
  await add<Run>("runs", r => ({ ref: { type: "run", id: r.id, deployment: r.deployment.id }, title: r.id, detail: `run · ${r.job ?? "job not recorded"}`, terms: [] }));
  const tasksSeen = new Set<string>();
  await add<Invocation>("invocations", i => {
    const k = i.deployment.id + "\u0000" + i.task;
    if (tasksSeen.has(k)) return null;
    tasksSeen.add(k);
    return { ref: { type: "task", id: i.task, deployment: i.deployment.id }, title: i.task, detail: `task · deployment ${short(i.deployment.id ?? "")}`, terms: i.task.split(/[._]/) };
  });
  return skipped.length
    ? { origin: "client", data: docs, reason: `No search index was exported; ${skipped.join(", ")} too large to index in the browser.` }
    : { origin: "client", data: docs, reason: "No search index was exported; this index was built in the browser from bounded collections." };
}

const short = (s: string) => (s.length > 12 ? s.slice(0, 8) + "…" : s);

/** Collapse invocation endpoints to their deployment's task, keeping layers and evidence. */
export async function deriveLineage(src: Source, max: number): Promise<Derived<LineageGraph>> {
  const edgesB = await bounded<LineageEdge>(src, "lineage_edges", max);
  const matsB = await bounded<Materialization>(src, "materializations", max);
  const assetsB = await bounded<Asset>(src, "assets", max);
  if (edgesB.state === "too_large" || matsB.state === "too_large" || assetsB.state === "too_large") {
    return { origin: "unavailable", data: { nodes: [], edges: [] }, reason: "No lineage index was exported and the collections are too large to derive one in the browser." };
  }
  const nodes = new Map<string, LineageGraph["nodes"][number]>();
  const node = (r: Ref, kind: string) => {
    const k = refKey(r);
    if (!nodes.has(k)) nodes.set(k, { ref: r, kind, group: null });
    return r;
  };
  const toTask = (r: Ref): Ref => (r.type === "invocation" ? { type: "task", id: r.task!, deployment: r.deployment } : r);
  for (const a of assetsB.rows) node({ type: "asset", id: a.id }, a.kind ?? "asset");
  const edges = new Map<string, LineageEdge>();
  for (const e of edgesB.rows) {
    const from = node(toTask(e.from), e.from.type === "asset" ? "asset" : "task");
    const to = node(toTask(e.to), e.to.type === "asset" ? "asset" : "task");
    const k = `${refKey(from)}>${refKey(to)}|${e.layer}`;
    if (!edges.has(k)) edges.set(k, { ...e, from, to });
  }
  for (const m of matsB.rows) {
    if (!m.producer) continue;
    const from = node(toTask(m.producer), "task");
    const to = node(m.asset, "asset");
    const k = `${refKey(from)}>${refKey(to)}|execution`;
    if (!edges.has(k)) edges.set(k, { type: "lineage_edge", id: "client:" + k, from, to, layer: "execution", evidence: { kind: "materialization", materialization: { type: "materialization", id: m.id } }, confidence: "verified" });
  }
  return { origin: "client", data: { nodes: [...nodes.values()], edges: [...edges.values()] }, reason: "No lineage index was exported; the graph was derived in the browser from lineage edges and materializations." };
}

export async function deriveRollup(src: Source, name: string, max: number): Promise<Derived<unknown[]>> {
  const root = await src.root();
  if (name === "asset_status") {
    const assetsB = await bounded<Asset>(src, "assets", max);
    const matsB = await bounded<Materialization>(src, "materializations", max);
    if (assetsB.state !== "ok") return { origin: "unavailable", data: [], reason: "Assets were not exported or are too many to summarize in the browser." };
    const latest = new Map<string, Materialization>();
    for (const m of matsB.rows) {
      const cur = latest.get(m.asset.id!);
      if (!cur || (m.accepted_at ?? "") > (cur.accepted_at ?? "")) latest.set(m.asset.id!, m);
    }
    const notEvaluated = ["recovery_holds", "checks", "unaccepted_work"].filter(d => root.coverage[d] !== "complete");
    const rows: AssetStatusRow[] = assetsB.rows.map(a => {
      const m = latest.get(a.id);
      const mine = matsB.rows.filter(x => x.asset.id === a.id);
      const count = mine.length;
      const partitioned = a.partitioning ? a.partitioning.dimensions.length > 0 : null;
      // Accepted materializations only: other partition states are not evaluated.
      const keys = partitioned ? [...new Set(mine.map(x => x.partition_key).filter((k): k is string => k != null))].sort().reverse().slice(0, 14) : [];
      return {
        asset: { type: "asset", id: a.id },
        // D10 worst-of over evaluated signals only. Nothing failing is known, but
        // holds/checks/unaccepted work were not evaluated, so health is unknown.
        health: a.kind === "observed_dataset" ? "observed" : notEvaluated.length ? "unknown" : "healthy",
        reason: notEvaluated.length ? { code: "signals_not_evaluated", summary: null, ref: null } : { code: "no_failing_signal", summary: null, ref: null },
        kind: a.kind ?? null, group: a.group ?? null, owners: a.owners ?? null, tags: a.tags ?? null, description: a.description ?? null,
        partitioned,
        producer: m?.producer ? { type: "task", id: m.producer.task ?? "", deployment: m.producer.deployment } : a.producer ?? null,
        latest_accepted_at: m?.accepted_at ?? null, latest_partition_key: (m?.accepted_at ? m.partition_key : keys[0] ?? m?.partition_key) ?? null,
        recent_partitions: keys.length ? keys.map(key => ({ key, state: "materialized" })) : null, partition_counts: count ? { materialized: count } : null, checks: null,
      };
    });
    return { origin: "client", data: rows, reason: "No asset status rollup was exported; summarized in the browser from assets and materializations." };
  }
  if (name === "open_work") {
    if (root.coverage.unaccepted_work !== "complete") return { origin: "unavailable", data: [], reason: "Unaccepted (queued, running, blocked) work is not evaluated in this export." };
    const b = await bounded<Attempt>(src, "attempts", max);
    if (b.state !== "ok") return { origin: "unavailable", data: [], reason: "Attempts were not exported or are too many to scan in the browser." };
    return { origin: "client", data: b.rows.filter(a => ["queued", "running", "blocked", "ready", "waiting", "deferred", "retry_waiting"].includes(a.status)) };
  }
  if (name === "run_daily") {
    const b = await bounded<Run>(src, "runs", max);
    if (b.state !== "ok" || !b.rows.some(r => r.created_at)) return { origin: "unavailable", data: [], reason: "Run instants are not recorded in this export." };
    const m = new Map<string, { job: string; day: string; runs: number; by_status: Record<string, number>; finished: number; duration_ms_sum: number }>();
    for (const r of b.rows) {
      if (!r.created_at) continue;
      const k = (r.job ?? "") + "|" + r.created_at.slice(0, 10);
      const x = m.get(k) ?? m.set(k, { job: r.job ?? "", day: r.created_at.slice(0, 10), runs: 0, by_status: {}, finished: 0, duration_ms_sum: 0 }).get(k)!;
      x.runs++;
      const s = r.status ?? "not_evaluated";
      x.by_status[s] = (x.by_status[s] ?? 0) + 1;
      if (r.duration_ms != null) { x.finished++; x.duration_ms_sum += r.duration_ms; }
    }
    return { origin: "client", data: [...m.values()] };
  }
  if (name === "task_daily" || name === "worker_hourly") {
    const b = await bounded<Attempt>(src, "attempts", max);
    if (b.state !== "ok" || !b.rows.some(a => a.started_at)) {
      return { origin: "unavailable", data: [], reason: "Attempt lifecycle instants (ready, claimed, started, finished) are not recorded in this export." };
    }
    return { origin: "unavailable", data: [], reason: "This rollup was not exported." };
  }
  return { origin: "unavailable", data: [], reason: "This rollup was not exported." };
}
