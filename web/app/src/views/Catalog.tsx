import { useMemo } from "preact/hooks";
import { useApp, useAsync } from "../app/context.ts";
import { href } from "../app/router.ts";
import { PartitionStrip } from "../components/charts.tsx";
import { VirtualList } from "../components/VirtualList.tsx";
import { AssetName, Head, NR, RefLink, Show, St } from "../components/ui.tsx";
import * as data from "../model/data.ts";
import { ago, count, partitionLabel } from "../model/format.ts";
import { status } from "../model/status.ts";
import type { AssetStatusRow } from "../source/types.ts";

const FACETS: { id: string; label: string; of: (r: AssetStatusRow) => string[] }[] = [
  { id: "kind", label: "Kind", of: r => [r.kind ?? "not recorded"] },
  { id: "health", label: "Health", of: r => [r.health] },
  { id: "group", label: "Group", of: r => [r.group ?? "not recorded"] },
  { id: "owner", label: "Owner", of: r => r.owners ?? ["not recorded"] },
  { id: "tag", label: "Tag", of: r => r.tags ?? [] },
  { id: "partitioned", label: "Partitioned", of: r => [r.partitioned == null ? "not recorded" : String(r.partitioned)] },
];
const facetLabel = (f: string, v: string) => (f === "health" ? status(v).label : f === "kind" ? (v === "observed_dataset" ? "Observed dataset" : v === "asset" ? "Asset" : v) : f === "partitioned" ? (v === "true" ? "Partitioned" : v === "false" ? "Unpartitioned" : v) : v);
const RANK: Record<string, number> = { held: 0, failed: 1, check_failed: 2, running: 3, check_warning: 4, unknown: 5, healthy: 6, observed: 7 };

export function CatalogView({ params }: { params: URLSearchParams }) {
  const app = useApp();
  const a = useAsync(async () => data.assetStatus(app), []);
  const q = params.get("q") ?? "";
  const sort = params.get("sort") ?? "key";
  const set = (k: string, v: string | null) => {
    const p = new URLSearchParams(params);
    if (v == null || v === "") p.delete(k); else p.set(k, v);
    location.hash = href.catalog(Object.fromEntries(p));
  };
  return (
    <>
      <Head crumbs={[[app.root.namespace, href.overview()], ["Catalog"]]} title="Catalog"
        sub="Assets and observed datasets in this export, with health rolled up from partitions, checks and holds."
        actions={<a class="btn" href={href.lineage()}>View as graph</a>} />
      <Show a={a} what="Reading assets">{d => <CatalogBody rows={d.data} reason={d.reason} q={q} sort={sort} params={params} set={set} />}</Show>
    </>
  );
}

function CatalogBody({ rows, reason, q, sort, params, set }: { rows: AssetStatusRow[]; reason?: string; q: string; sort: string; params: URLSearchParams; set: (k: string, v: string | null) => void }) {
  const selected = (f: string) => params.getAll(f).flatMap(v => v.split(",")).filter(Boolean);
  const filtered = useMemo(() => {
    const needle = q.trim().toLowerCase();
    let out = rows.filter(r => FACETS.every(f => { const sel = selected(f.id); return !sel.length || f.of(r).some(v => sel.includes(v)); }));
    if (needle) out = out.filter(r => (r.asset.id ?? "").toLowerCase().includes(needle) || (r.description ?? "").toLowerCase().includes(needle) || (r.tags ?? []).some(t => t.toLowerCase().includes(needle)));
    const by: Record<string, (a: AssetStatusRow, b: AssetStatusRow) => number> = {
      key: (a, b) => (a.asset.id! < b.asset.id! ? -1 : 1),
      health: (a, b) => (RANK[a.health] ?? 9) - (RANK[b.health] ?? 9) || (a.asset.id! < b.asset.id! ? -1 : 1),
      recent: (a, b) => (b.latest_accepted_at ?? "").localeCompare(a.latest_accepted_at ?? ""),
    };
    return out.sort(by[sort] ?? by.key);
  }, [rows, q, sort, params.toString()]);
  const counts = (f: typeof FACETS[number]) => {
    const m = new Map<string, number>();
    for (const r of rows) for (const v of f.of(r)) m.set(v, (m.get(v) ?? 0) + 1);
    return [...m.entries()].sort((a, b) => b[1] - a[1] || (a[0] < b[0] ? -1 : 1)).slice(0, 14);
  };
  const toggle = (f: string, v: string) => {
    const cur = selected(f);
    set(f, (cur.includes(v) ? cur.filter(x => x !== v) : [...cur, v]).join(","));
  };
  return (
    <div class="catalog">
      <aside class="facets card" aria-label="Filters">
        {FACETS.map(f => {
          const cs = counts(f);
          if (!cs.length) return null;
          return (
            <fieldset key={f.id}>
              <legend>{f.label}</legend>
              {cs.map(([v, n]) => (
                <label key={v}><input type="checkbox" checked={selected(f.id).includes(v)} onChange={() => toggle(f.id, v)} /> <span>{facetLabel(f.id, v)}</span><span class="c">{n}</span></label>
              ))}
            </fieldset>
          );
        })}
      </aside>
      <div>
        <div class="filterbar">
          <label class="sr-only" for="cat-q">Filter assets</label>
          <input id="cat-q" type="search" placeholder="Filter by key, description or tag" value={q} onChange={e => set("q", (e.target as HTMLInputElement).value)} />
          <label>Sort <select value={sort} onChange={e => set("sort", (e.target as HTMLSelectElement).value)}>
            <option value="key">Key</option><option value="health">Health (worst first)</option><option value="recent">Last materialized</option>
          </select></label>
          <span class="muted" role="status">{count(filtered.length)} of {count(rows.length)}</span>
        </div>
        {reason && <p class="gap-note">{reason}</p>}
        <div class="card">
          <VirtualList items={filtered} rowHeight={58} label="Assets"
            header={<><span role="columnheader" class="c-key">Asset</span><span role="columnheader" class="c-health">Health</span><span role="columnheader" class="c-parts">Recent partitions</span><span role="columnheader" class="c-last">Last materialized</span><span role="columnheader" class="c-checks">Checks</span><span role="columnheader" class="c-prod">Producer</span></>}
            render={r => <AssetRow r={r} />} />
          {!filtered.length && <p class="empty-note pad">No assets match these filters.</p>}
        </div>
      </div>
    </div>
  );
}

function AssetRow({ r }: { r: AssetStatusRow }) {
  const { cut } = useApp();
  const c = r.checks;
  return (
    <>
      <span role="cell" class="c-key">
        <a class="link" href={href.asset(r.asset.id!)}><AssetName id={r.asset.id!} /></a>
        {r.kind === "observed_dataset" && <span class="kind-badge">observed</span>}
        <span class="desc faint">{r.description ?? ""}</span>
      </span>
      <span role="cell" class="c-health"><St code={r.health} title={r.reason?.summary ?? r.reason?.code ?? undefined} /></span>
      <span role="cell" class="c-parts">{r.recent_partitions ? <PartitionStrip cells={r.recent_partitions} label={`Recent partitions of ${r.asset.id}`} /> : r.partitioned === false ? <span class="faint">unpartitioned</span> : r.partition_counts ? <span class="faint">{count(r.partition_counts.materialized ?? 0)} materialized</span> : <NR kind="not exported" />}</span>
      <span role="cell" class="c-last num">{r.latest_accepted_at ? <span title={r.latest_accepted_at}>{ago(r.latest_accepted_at, cut)}{r.latest_partition_key ? <span class="faint"> · {partitionLabel(r.latest_partition_key)}</span> : null}</span> : r.latest_partition_key ? <span class="mono">{partitionLabel(r.latest_partition_key)}</span> : <NR />}</span>
      <span role="cell" class="c-checks">{c ? (c.total ? <span class={c.failed ? "fail-ink" : c.warned ? "warn-ink" : ""}>{(c.passed ?? 0)}/{c.total} passing{c.warned ? ` · ${c.warned} warn` : ""}</span> : <span class="faint">no checks</span>) : <NR kind="not evaluated" />}</span>
      <span role="cell" class="c-prod">{r.producer ? <RefLink r={r.producer} /> : r.kind === "observed_dataset" ? <span class="faint">external</span> : <NR />}</span>
    </>
  );
}
