// Layered (Sugiyama) layout off the main thread with dagre's tight-tree
// ranker (D3). Input is adjacency only; the layout is never exported.
import { graphlib, layout } from "@dagrejs/dagre";

export interface LayoutRequest { id: number; nodes: { id: string; w: number; h: number }[]; edges: { v: string; w: string }[] }
export interface LayoutResponse {
  id: number; ms: number; width: number; height: number;
  nodes: Record<string, [number, number]>; edges: { v: string; w: string; points: [number, number][] }[];
}

self.onmessage = (e: MessageEvent<LayoutRequest>) => {
  const t0 = performance.now();
  const { id, nodes, edges } = e.data;
  const g = new graphlib.Graph({ multigraph: false });
  g.setGraph({ rankdir: "LR", ranker: "tight-tree", nodesep: 18, ranksep: 70, edgesep: 8, marginx: 20, marginy: 20 });
  g.setDefaultEdgeLabel(() => ({}));
  for (const n of nodes) g.setNode(n.id, { width: n.w, height: n.h });
  for (const ed of edges) if (ed.v !== ed.w && g.hasNode(ed.v) && g.hasNode(ed.w)) g.setEdge(ed.v, ed.w);
  layout(g);
  const out: LayoutResponse = { id, ms: 0, width: g.graph().width ?? 0, height: g.graph().height ?? 0, nodes: {}, edges: [] };
  for (const n of g.nodes()) { const v = g.node(n); out.nodes[n] = [v.x, v.y]; }
  for (const ed of g.edges()) {
    const pts = (g.edge(ed).points ?? []) as { x: number; y: number }[];
    out.edges.push({ v: ed.v, w: ed.w, points: pts.map(p => [p.x, p.y]) });
  }
  out.ms = performance.now() - t0;
  (self as unknown as Worker).postMessage(out);
};
