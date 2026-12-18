// Lineage graph of tasks and assets. Declared, execution, observed and
// attested edges are separate layers and are never merged. Layout runs in a
// Web Worker (dagre, tight-tree) and is cached by graph digest.
import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { useApp, useAsync, type App } from "../app/context.ts";
import { href, parseRefParam, refHref, refParam } from "../app/router.ts";
import { PartitionStrip } from "../components/charts.tsx";
import { layoutGraph } from "../components/layout.ts";
import { Card, Empty, Head, KV, Loading, NR, RefLink, Show, Spark, St } from "../components/ui.tsx";
import * as data from "../model/data.ts";
import { ago, duration, humanize, pct } from "../model/format.ts";
import { hue, status } from "../model/status.ts";
import type { Derived } from "../source/source.ts";
import { refKey, type AssetStatusRow, type LineageEdge, type LineageGraph, type Ref, type TaskDailyRow } from "../source/types.ts";

const LAYERS = ["declared", "execution", "observed", "attested"] as const;
const NW = 210, NH = 58;
const WHOLE_GRAPH_LIMIT = 2000;
const DEFAULT_FOCUS_THRESHOLD = 300;

interface GNode { key: string; ref: Ref; kind: string; group: string | null }
interface Model { nodes: Map<string, GNode>; edges: LineageEdge[]; out: Map<string, LineageEdge[]>; inc: Map<string, LineageEdge[]> }

function build(g: LineageGraph, layers: Set<string>): Model {
  const nodes = new Map<string, GNode>();
  const add = (r: Ref, kind?: string | null, group?: string | null) => {
    const k = refKey(r);
    if (!nodes.has(k)) nodes.set(k, { key: k, ref: r, kind: kind ?? r.type, group: group ?? null });
    return k;
  };
  for (const n of g.nodes) add(n.ref, n.kind, n.group);
  const edges = g.edges.filter(e => layers.has(e.layer));
  const out = new Map<string, LineageEdge[]>(), inc = new Map<string, LineageEdge[]>();
  for (const e of g.edges) { add(e.from, e.from.type); add(e.to, e.to.type); }
  for (const e of edges) {
    const f = refKey(e.from), t = refKey(e.to);
    (out.get(f) ?? out.set(f, []).get(f)!).push(e);
    (inc.get(t) ?? inc.set(t, []).get(t)!).push(e);
  }
  return { nodes, edges, out, inc };
}

function closure(m: Model, start: string, dir: "up" | "down", depth: number): Set<string> {
  const seen = new Set<string>([start]);
  let frontier = [start];
  for (let d = 0; d < depth && frontier.length; d++) {
    const next: string[] = [];
    for (const k of frontier) for (const e of (dir === "down" ? m.out.get(k) : m.inc.get(k)) ?? []) {
      const o = refKey(dir === "down" ? e.to : e.from);
      if (!seen.has(o)) { seen.add(o); next.push(o); }
    }
    frontier = next;
  }
  return seen;
}

async function loadMetrics(app: App) {
  const [td, as] = await Promise.all([data.taskDaily(app), data.assetStatus(app)]);
  return { td, as };
}

export function LineageView({ params }: { params: URLSearchParams }) {
  const app = useApp();
  const g = useAsync(() => app.src.lineage(), []);
  const metrics = useAsync(() => loadMetrics(app), []);
  return (
    <>
      <Head crumbs={[[app.root.namespace, href.overview()], ["Lineage"]]} title="Lineage"
        sub="Tasks (square) and assets (rounded). Each evidence layer is drawn separately and toggled independently." />
      <Show a={g} what="Reading lineage">{d => <Graph g={d} params={params} metrics={metrics.state === "ok" ? metrics.value : null} />}</Show>
    </>
  );
}

function setParams(params: URLSearchParams, patch: Record<string, string | null>) {
  const p = new URLSearchParams(params);
  for (const [k, v] of Object.entries(patch)) if (v == null || v === "") p.delete(k); else p.set(k, v);
  location.hash = href.lineage(Object.fromEntries(p));
}

function Graph({ g, params, metrics }: { g: Derived<LineageGraph>; params: URLSearchParams; metrics: { td: Derived<TaskDailyRow[]>; as: Derived<AssetStatusRow[]> } | null }) {
  const app = useApp();
  const layers = new Set((params.get("layers") ?? LAYERS.join(",")).split(",").filter(Boolean));
  const focus = parseRefParam(params.get("focus"));
  const depthP = params.get("depth") ?? "2";
  const depth = depthP === "all" ? 1e9 : Math.max(1, Number(depthP) || 2);
  const metric = params.get("metric") ?? "status";
  const whole = params.get("whole") === "1";
  const model = useMemo(() => build(g.data, layers), [g, params.get("layers")]);
  const focusKey = focus ? [...model.nodes.keys()].find(k => matchesRef(model.nodes.get(k)!.ref, focus)) ?? null : null;
  const visible = useMemo(() => {
    if (focusKey) return new Set([...closure(model, focusKey, "up", depth), ...closure(model, focusKey, "down", depth)]);
    if (model.nodes.size <= DEFAULT_FOCUS_THRESHOLD || (whole && model.nodes.size <= WHOLE_GRAPH_LIMIT)) return new Set(model.nodes.keys());
    return null;
  }, [model, focusKey, depth, whole]);
  const layerCount = (l: string) => g.data.edges.filter(e => e.layer === l).length;
  const toolbar = (
    <div class="lin-toolbar" role="toolbar" aria-label="Graph options">
      <fieldset class="layers"><legend class="sr-only">Layers</legend>
        {LAYERS.map(l => (
          <label key={l} class={`layer-${l}`}><input type="checkbox" checked={layers.has(l)} onChange={() => {
            const s = new Set(layers); if (s.has(l)) s.delete(l); else s.add(l);
            setParams(params, { layers: [...s].join(",") || "none" });
          }} /> <svg width="22" height="8" aria-hidden="true"><line class={`edge ${l}`} x1="0" y1="4" x2="22" y2="4" /></svg> {humanize(l)} <span class="faint">{layerCount(l)}</span></label>
        ))}
      </fieldset>
      <label>Depth <select value={depthP} onChange={e => setParams(params, { depth: (e.target as HTMLSelectElement).value })} disabled={!focusKey}>
        <option value="1">1</option><option value="2">2</option><option value="3">3</option><option value="all">all</option></select></label>
      <label>Metric <select value={metric} onChange={e => setParams(params, { metric: (e.target as HTMLSelectElement).value })}>
        <option value="status">Status &amp; freshness</option><option value="duration">Duration p50</option><option value="queue">Queue wait p50</option><option value="failure">Failure rate</option></select></label>
      {focusKey && <button class="btn" type="button" onClick={() => setParams(params, { focus: null, sel: null })}>Clear focus</button>}
    </div>
  );
  if (!g.data.nodes.length && !g.data.edges.length) {
    return <Card title="Lineage">{g.origin === "unavailable" ? <p>{g.reason}</p> : <Empty>This export has no lineage edges.</Empty>}</Card>;
  }
  return (
    <>
      {toolbar}
      {g.origin !== "exported" && <p class="gap-note">{g.reason}</p>}
      {focus && !focusKey && <p class="gap-note">The focused node is not part of this export's lineage.</p>}
      {visible ? <Canvas model={model} visible={visible} focusKey={focusKey} params={params} metric={metric} metrics={metrics} />
        : <FocusPicker model={model} onWhole={() => setParams(params, { whole: "1" })} count={model.nodes.size} />}
      <p class="muted section">Layout is computed in your browser and is not part of the export. {app.root.derived.lineage ? "Adjacency from the exported lineage index." : ""}</p>
    </>
  );
}

const matchesRef = (a: Ref, b: Ref) => a.type === b.type && a.id === b.id && (!b.deployment || a.deployment === b.deployment);

function FocusPicker({ model, onWhole, count }: { model: Model; onWhole: () => void; count: number }) {
  const top = [...model.nodes.values()].map(n => [n, (model.out.get(n.key)?.length ?? 0) + (model.inc.get(n.key)?.length ?? 0)] as const).sort((a, b) => b[1] - a[1]).slice(0, 12);
  return (
    <Card title={`${count.toLocaleString("en-US")} nodes: choose a focus`}>
      <p>Graphs above {DEFAULT_FOCUS_THRESHOLD} nodes open on a neighborhood. Search (<kbd>/</kbd>) and open “Lineage ↗” from an asset, or pick a well-connected node:</p>
      <ul class="pill-row">{top.map(([n, d]) => <li key={n.key}><a class="btn" href={href.lineage({ focus: refParam(n.ref), depth: "2" })}>{n.ref.id} <span class="faint">{d} edges</span></a></li>)}</ul>
      {count <= WHOLE_GRAPH_LIMIT && <button class="btn" type="button" onClick={onWhole}>Show the whole graph ({count} nodes)</button>}
    </Card>
  );
}

interface View { x: number; y: number; k: number }

function Canvas({ model, visible, focusKey, params, metric, metrics }: {
  model: Model; visible: Set<string>; focusKey: string | null; params: URLSearchParams; metric: string;
  metrics: { td: Derived<TaskDailyRow[]>; as: Derived<AssetStatusRow[]> } | null;
}) {
  const app = useApp();
  const nodes = useMemo(() => [...visible].map(k => model.nodes.get(k)!).filter(Boolean), [visible, model]);
  const edges = useMemo(() => model.edges.filter(e => visible.has(refKey(e.from)) && visible.has(refKey(e.to))), [visible, model]);
  const lay = useAsync(() => layoutGraph(nodes.map(n => ({ id: n.key, w: NW, h: NH })), edges.map(e => ({ v: refKey(e.from), w: refKey(e.to) }))), [nodes, edges]);
  const sel = params.get("sel");
  const selKey = sel ? [...visible].find(k => refParam(model.nodes.get(k)!.ref) === sel) ?? null : focusKey;
  const box = useRef<HTMLDivElement>(null);
  const [size, setSize] = useState({ w: 900, h: 560 });
  const [view, setView] = useState<View>({ x: 0, y: 0, k: 1 });
  useEffect(() => {
    const el = box.current;
    if (!el) return;
    const ro = new ResizeObserver(() => setSize({ w: el.clientWidth, h: el.clientHeight }));
    ro.observe(el);
    return () => ro.disconnect();
  }, []);
  const fit = () => {
    if (lay.state !== "ok") return;
    const { width, height } = lay.value;
    // Fit, but never below a readable zoom: wide graphs open at their
    // upstream (left) end and pan; the minimap shows the rest.
    const k = Math.min(1.1, Math.max(0.6, Math.min(size.w / (width + 40), size.h / (height + 40))));
    setView({ k, x: width * k <= size.w ? (size.w - width * k) / 2 : 12, y: height * k <= size.h ? (size.h - height * k) / 2 : 12 });
  };
  useEffect(fit, [lay.state === "ok" ? lay.value.digest : "", size.w, size.h]);
  useEffect(() => {
    if (lay.state === "ok") document.documentElement.dataset.layoutMs = String(Math.round(lay.value.ms)) + (lay.value.cached ? ":" + lay.value.cached : "");
  }, [lay]);
  const hl = useMemo(() => selKey ? new Set([...closure(model, selKey, "up", 1e9), ...closure(model, selKey, "down", 1e9)]) : null, [selKey, model]);
  const drag = useRef<{ x: number; y: number; vx: number; vy: number } | null>(null);
  const statusOf = useMemo(() => new Map((metrics?.as.data ?? []).map(r => [r.asset.id!, r])), [metrics]);
  const daily = useMemo(() => {
    const m = new Map<string, TaskDailyRow[]>();
    for (const r of metrics?.td.data ?? []) (m.get(r.task.id!) ?? m.set(r.task.id!, []).get(r.task.id!)!).push(r);
    return m;
  }, [metrics]);
  const days = data.windowDays(app.cut);
  if (lay.state !== "ok") return lay.state === "error" ? <Card title="Layout failed"><p>{lay.error.message}</p></Card> : <Loading what={`Laying out ${nodes.length} nodes`} />;
  const L = lay.value;
  // Viewport culling for large graphs.
  const vx0 = -view.x / view.k, vy0 = -view.y / view.k, vx1 = vx0 + size.w / view.k, vy1 = vy0 + size.h / view.k;
  const inView = (x: number, y: number) => x + NW / 2 >= vx0 && x - NW / 2 <= vx1 && y + NH / 2 >= vy0 && y - NH / 2 <= vy1;
  const cull = nodes.length > DEFAULT_FOCUS_THRESHOLD;
  const shown = cull ? nodes.filter(n => { const p = L.nodes[n.key]; return p && inView(p[0], p[1]); }) : nodes;
  const shownSet = new Set(shown.map(n => n.key));
  const pathOf = new Map(L.edges.map(e => [e.v + ">" + e.w, e.points]));
  const select = (n: GNode) => setParams(params, { sel: refParam(n.ref) });
  const onWheel = (e: WheelEvent) => {
    e.preventDefault();
    const rect = box.current!.getBoundingClientRect();
    const mx = e.clientX - rect.left, my = e.clientY - rect.top;
    const k = Math.min(3, Math.max(0.03, view.k * Math.exp(-e.deltaY * 0.0015)));
    setView({ k, x: mx - ((mx - view.x) / view.k) * k, y: my - ((my - view.y) / view.k) * k });
  };
  const zoom = (f: number) => setView(v => { const k = Math.min(3, Math.max(0.03, v.k * f)); return { k, x: size.w / 2 - ((size.w / 2 - v.x) / v.k) * k, y: size.h / 2 - ((size.h / 2 - v.y) / v.k) * k }; });
  const selNode = selKey ? model.nodes.get(selKey) ?? null : null;
  return (
    <div class="lineage-wrap">
      <div class="lineage-canvas" ref={box} onWheel={onWheel}
        onPointerDown={e => { if ((e.target as Element).closest("g.node")) return; drag.current = { x: e.clientX, y: e.clientY, vx: view.x, vy: view.y }; (e.currentTarget as HTMLElement).setPointerCapture(e.pointerId); }}
        onPointerMove={e => { const d = drag.current; if (d) setView(v => ({ ...v, x: d.vx + e.clientX - d.x, y: d.vy + e.clientY - d.y })); }}
        onPointerUp={() => { drag.current = null; }}>
        <svg width={size.w} height={size.h} role="group" aria-label={`Lineage graph: ${nodes.length} nodes, ${edges.length} edges. Tab to a node and press Enter to inspect it.`}>
          <defs>
            {["declared", "execution", "observed", "attested", "hl"].map(l => <marker key={l} id={`arrow-${l}`} viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0 0L8 4L0 8z" class={`arrowhead ${l}`} /></marker>)}
          </defs>
          <g transform={`translate(${view.x},${view.y}) scale(${view.k})`}>
            {edges.map(e => {
              const f = refKey(e.from), t = refKey(e.to);
              if (cull && !shownSet.has(f) && !shownSet.has(t)) return null;
              const pts = pathOf.get(f + ">" + t);
              if (!pts) return null;
              const off = LAYERS.indexOf(e.layer) * 3 - 3;
              const d = "M" + pts.map(p => `${p[0]},${p[1] + off}`).join("L");
              const on = hl ? hl.has(f) && hl.has(t) : false;
              return <path key={e.id} class={`edge ${e.layer}${on ? " hl" : ""}${hl && !on ? " dim" : ""}`} d={d} marker-end={`url(#arrow-${on ? "hl" : e.layer})`}><title>{`${humanize(e.layer)} edge · ${humanize(e.evidence.kind)}${e.evidence.parameter ? " " + String(e.evidence.parameter) : ""}${e.confidence ? " · " + e.confidence : ""}`}</title></path>;
            })}
            {shown.map(n => {
              const p = L.nodes[n.key];
              if (!p) return null;
              const st = n.ref.type === "asset" ? statusOf.get(n.ref.id!) : null;
              const rows = n.ref.type === "task" ? daily.get(n.ref.id!) ?? [] : [];
              const dim = hl && !hl.has(n.key);
              const observed = n.kind === "observed_dataset";
              const state = n.ref.type === "asset" ? st?.health ?? null : rows.length ? (rows.some(r => (r.failed ?? 0) > 0 && r.day === days[days.length - 1]) ? "failed" : "succeeded") : null;
              const label = n.ref.type === "asset" ? n.ref.id! : n.ref.id!;
              const dot = label.lastIndexOf(".");
              const ns = n.ref.type === "asset" ? (dot > 0 ? label.slice(0, dot) : "asset") : n.group ?? (n.ref.deployment ? "deployment " + n.ref.deployment.slice(0, 8) : "task");
              const short = n.ref.type === "asset" && dot > 0 ? label.slice(dot + 1) : label;
              const series = rows.length ? days.map(dd => { const r = rows.find(x => x.day === dd); if (!r) return null; return metric === "queue" ? r.queue_wait_p50_ms ?? null : metric === "failure" ? (r.attempts ? (r.failed ?? 0) / r.attempts * 100 : null) : r.duration_p50_ms ?? null; }) : [];
              const all = rows.reduce((s, r) => s + r.attempts, 0);
              const meta = n.ref.type === "task"
                ? rows.length ? (metric === "failure" ? `failure ${pct(rows.reduce((s, r) => s + (r.failed ?? 0), 0), all) ?? "—"} · ${all} attempts` : `p50 ${duration(median(rows.map(r => metric === "queue" ? r.queue_wait_p50_ms : r.duration_p50_ms))) ?? "—"} · ${all} attempts`) : "metrics not recorded"
                : st?.latest_accepted_at ? `materialized ${ago(st.latest_accepted_at, app.cut)}` : st?.partition_counts?.materialized ? `${st.partition_counts.materialized} materialized · time not recorded` : observed ? "observed (external)" : st ? "no accepted materialization" : "status not evaluated";
              const vis = [(n.ref.type === "asset" ? (observed ? "OBSERVED · " : "ASSET · ") : "TASK · ") + trunc(ns, 22), trunc(short, 26), trunc(meta, n.ref.type === "task" && series.some(x => x != null) ? 22 : 32)];
              return (
                <g key={n.key} class={`node ${n.ref.type === "asset" ? "asset" : "task"}${observed ? " observed" : ""}${selKey === n.key ? " sel" : ""}${dim ? " dim" : ""}`}
                  transform={`translate(${p[0] - NW / 2},${p[1] - NH / 2})`} onClick={() => select(n)}>
                  <g aria-hidden="true">
                    <rect class="box" width={NW} height={NH} rx={n.ref.type === "asset" ? 10 : 2} />
                    <rect class={`edgebar m-${hue(state)}`} width={4} height={NH - 2} x={1} y={1} rx={2} />
                    <text class="kindtag" x={12} y={14}>{vis[0]}</text>
                    <text class="title" x={12} y={31}>{vis[1]}</text>
                    <text class="meta" x={12} y={48}>{vis[2]}</text>
                    {n.ref.type === "task" && series.some(x => x != null) && <MiniSpark values={series} x={NW - 62} y={36} />}
                    {n.ref.type === "asset" && st?.recent_partitions && <MiniStrip cells={st.recent_partitions.slice(0, 14)} x={NW - 62} y={40} />}
                  </g>
                  {/* The focus target carries the name; visible text is decorative and repeated in it. */}
                  <rect class="hit" width={NW} height={NH} rx={n.ref.type === "asset" ? 10 : 2} {...SVG_FOCUSABLE} role="button"
                    aria-label={`${n.ref.type === "asset" ? (observed ? "Observed dataset" : "Asset") : "Task"} ${label}${state ? ", " + status(state).label : ""}. ${meta}`}
                    aria-pressed={selKey === n.key}
                    onKeyDown={e => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); select(n); } }} />
                </g>
              );
            })}
          </g>
        </svg>
        <div class="zoomctl" role="group" aria-label="Zoom">
          <button type="button" class="btn" aria-label="Zoom in" onClick={() => zoom(1.25)}>+</button>
          <button type="button" class="btn" aria-label="Zoom out" onClick={() => zoom(0.8)}>−</button>
          <button type="button" class="btn" onClick={fit}>Fit</button>
        </div>
        <Minimap L={L} nodes={nodes} view={view} size={size} onCenter={(x, y) => setView(v => ({ ...v, x: size.w / 2 - x * v.k, y: size.h / 2 - y * v.k }))} />
        <div class="lin-legend faint" aria-hidden="true">{nodes.length} nodes · {edges.length} edges{cull ? ` · ${shown.length} in view` : ""}{L.cached ? " · cached layout" : ` · layout ${Math.round(L.ms)} ms`}</div>
      </div>
      <aside class="inspector" aria-label="Inspector">
        {selNode ? <Inspector n={selNode} model={model} metrics={metrics} params={params} /> : <p class="muted">Select a node (click, or Tab and Enter) to inspect it. Its full upstream and downstream closure is highlighted.</p>}
      </aside>
    </div>
  );
}

// SVG attributes are case-sensitive: Preact would write "tabIndex" verbatim.
const SVG_FOCUSABLE = { tabindex: 0 } as Record<string, number>;
const trunc = (s: string, n: number) => (s.length > n ? s.slice(0, n - 1) + "…" : s);
const median = (xs: (number | null | undefined)[]) => { const v = xs.filter((x): x is number => x != null).sort((a, b) => a - b); return v.length ? v[Math.floor(v.length / 2)] : null; };

function MiniSpark({ values, x, y }: { values: (number | null)[]; x: number; y: number }) {
  const pts = values.map((v, i) => [i, v] as const).filter((p): p is readonly [number, number] => p[1] != null);
  if (pts.length < 2) return null;
  const max = Math.max(...pts.map(p => p[1])) || 1;
  const d = "M" + pts.map(([i, v]) => `${x + (i / (values.length - 1)) * 52},${y + 14 - (v / max) * 14}`).join("L");
  return <path class="mini-ln" d={d} />;
}
function MiniStrip({ cells, x, y }: { cells: { key: string; state: string }[]; x: number; y: number }) {
  const w = 52 / Math.max(1, cells.length);
  return <g>{cells.slice().reverse().map((c, i) => <rect key={c.key} class={`m m-${hue(c.state)}${c.state === "completed_empty" ? " p-outline" : ""}`} x={x + i * w} y={y} width={Math.max(1, w - 1)} height={8} />)}</g>;
}

function Minimap({ L, nodes, view, size, onCenter }: { L: { width: number; height: number; nodes: Record<string, [number, number]> }; nodes: GNode[]; view: View; size: { w: number; h: number }; onCenter: (x: number, y: number) => void }) {
  const W = 180, H = 110;
  const s = Math.min(W / Math.max(1, L.width), H / Math.max(1, L.height));
  return (
    <svg class="minimap" width={W} height={H} role="img" aria-label="Minimap" onClick={e => { const r = (e.currentTarget as SVGElement).getBoundingClientRect(); onCenter((e.clientX - r.left) / s, (e.clientY - r.top) / s); }}>
      {nodes.map(n => { const p = L.nodes[n.key]; return p ? <rect key={n.key} class={n.ref.type === "asset" ? "mm-asset" : "mm-task"} x={(p[0] - NW / 2) * s} y={(p[1] - NH / 2) * s} width={Math.max(1, NW * s)} height={Math.max(1, NH * s)} /> : null; })}
      <rect class="mm-view" x={(-view.x / view.k) * s} y={(-view.y / view.k) * s} width={(size.w / view.k) * s} height={(size.h / view.k) * s} />
    </svg>
  );
}

function Inspector({ n, model, metrics, params }: { n: GNode; model: Model; metrics: { td: Derived<TaskDailyRow[]>; as: Derived<AssetStatusRow[]> } | null; params: URLSearchParams }) {
  const app = useApp();
  const up = (model.inc.get(n.key) ?? []), down = (model.out.get(n.key) ?? []);
  const focusBtn = <a class="btn" href={href.lineage({ ...Object.fromEntries(params), focus: refParam(n.ref), sel: null as unknown as string })}>Focus here</a>;
  const target = refHref(n.ref);
  const edgeList = (es: LineageEdge[], dir: "from" | "to") => es.length ? <ul class="edge-list">{es.map(e => <li key={e.id}><span class={`layer-chip ${e.layer}`}>{e.layer}</span> <RefLink r={e[dir]} /> <span class="faint">{humanize(e.evidence.kind)}{e.evidence.parameter ? " " + String(e.evidence.parameter) : ""}</span></li>)}</ul> : <p class="faint">none in the selected layers</p>;
  if (n.ref.type === "asset") {
    const st = metrics?.as.data.find(r => r.asset.id === n.ref.id) ?? null;
    return (
      <>
        <span class="kind-badge">{n.kind === "observed_dataset" ? "observed dataset" : "asset"}</span>
        <h3><a class="link" href={target!}>{n.ref.id}</a></h3>
        <div class="pill-row">{st ? <St code={st.health} /> : <NR kind="not evaluated" />} {focusBtn}</div>
        {st?.description && <p class="muted">{st.description}</p>}
        <KV rows={[
          ["Last accepted", st?.latest_accepted_at ? ago(st.latest_accepted_at, app.cut) : <NR />],
          ["Partitions", st?.recent_partitions ? <PartitionStrip cells={st.recent_partitions} label="Recent partitions" /> : st?.partitioned === false ? "unpartitioned" : <NR />],
          ["Producer", st?.producer ? <RefLink r={st.producer} /> : <NR />],
        ]} />
        <h4>Upstream</h4>{edgeList(up, "from")}
        <h4>Downstream</h4>{edgeList(down, "to")}
      </>
    );
  }
  const rows = (metrics?.td.data ?? []).filter(r => r.task.id === n.ref.id);
  const attempts = rows.reduce((s, r) => s + r.attempts, 0);
  const failed = rows.reduce((s, r) => s + (r.failed ?? 0), 0);
  const retried = rows.reduce((s, r) => s + (r.retried ?? 0), 0);
  const days = data.windowDays(app.cut);
  return (
    <>
      <span class="kind-badge">task</span>
      <h3><a class="link" href={target!}>{n.ref.id}</a></h3>
      <div class="pill-row">{focusBtn}</div>
      {rows.length ? (
        <>
          <KV rows={[
            ["Attempts · 14d", attempts.toLocaleString("en-US")],
            ["Failure rate", pct(failed, attempts) ?? "—"],
            ["Retries", String(retried)],
            ["Duration p50 / p95", `${duration(median(rows.map(r => r.duration_p50_ms))) ?? "—"} / ${duration(Math.max(...rows.map(r => r.duration_p95_ms ?? 0))) ?? "—"}`],
            ["Queue wait p50 / p95", `${duration(median(rows.map(r => r.queue_wait_p50_ms))) ?? "—"} / ${duration(Math.max(...rows.map(r => r.queue_wait_p95_ms ?? 0))) ?? "—"}`],
          ]} />
          <Spark values={days.map(d => rows.find(r => r.day === d)?.duration_p50_ms ?? null)} w={240} h={30} label="Duration p50 per day, 14 days" />
        </>
      ) : <p class="gap-note">Runtime metrics need attempt lifecycle instants; {metrics?.td.reason ?? "they are not recorded in this export."}</p>}
      <h4>Inputs</h4>{edgeList(up, "from")}
      <h4>Outputs</h4>{edgeList(down, "to")}
    </>
  );
}
