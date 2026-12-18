// Dense marks. SVG with one shape per mark, a <title> tooltip on every mark,
// and a table alternative where marks are not individually focusable.
import type { ComponentChildren } from "preact";
import { clock, partitionLabel } from "../model/format.ts";
import { hue, status } from "../model/status.ts";

export interface Seg { start: number; end: number; hue: string; title: string; href?: string; pattern?: "wait" | "outline" | "hatch" }
export interface Lane { key: string; label: ComponentChildren; href?: string; segs: Seg[]; off?: { start: number; end: number; title: string }[] }

const W = 1000;

export function Axis({ from, to, label = "UTC" }: { from: number; to: number; label?: string }) {
  const span = to - from;
  const step = [1e3, 5e3, 10e3, 15e3, 30e3, 60e3, 300e3, 900e3, 3600e3, 3 * 3600e3, 6 * 3600e3, 86400e3, 7 * 86400e3].find(s => span / s <= 8) ?? 30 * 86400e3;
  const ticks: number[] = [];
  for (let t = Math.ceil(from / step) * step; t <= to; t += step) ticks.push(t);
  const fmt = (t: number) => (step >= 86400e3 ? new Date(t).toISOString().slice(5, 10) : step < 60e3 ? new Date(t).toISOString().slice(11, 19) : clock(new Date(t).toISOString())!);
  return (
    <div class="axis-row" aria-hidden="true">
      <div class="lab faint">{label}</div>
      <div class="ticks">{ticks.map(t => <span key={t} style={{ left: `${((t - from) / span) * 100}%` }}>{fmt(t)}</span>)}</div>
    </div>
  );
}

export function Swimlane({ lanes, from, to, cut, axisLabel }: { lanes: Lane[]; from: number; to: number; cut?: number; axisLabel?: string }) {
  const x = (t: number) => ((Math.min(Math.max(t, from), to) - from) / (to - from)) * W;
  return (
    <div class="swimlane" role="group" aria-label="Timeline">
      {lanes.map(l => (
        <div class="row" key={l.key}>
          <div class="lab">{l.href ? <a class="link" href={l.href}>{l.label}</a> : l.label}</div>
          <svg class="track" viewBox={`0 0 ${W} 20`} preserveAspectRatio="none" role="group" aria-label={`${l.segs.length} segments`}>
            {(l.off ?? []).map((o, i) => <rect key={"o" + i} class="off" x={x(o.start)} y={0} width={Math.max(1, x(o.end) - x(o.start))} height={20}><title>{o.title}</title></rect>)}
            {l.segs.map((s, i) => {
              const r = <rect class={`m m-${s.hue}${s.pattern ? " p-" + s.pattern : ""}`} x={x(s.start)} y={3} width={Math.max(1.5, x(s.end) - x(s.start))} height={14}><title>{s.title}</title></rect>;
              return s.href ? <a key={i} href={s.href} tabIndex={-1}>{r}</a> : <g key={i}>{r}</g>;
            })}
            {cut != null && cut <= to && <line class="cutline" x1={x(cut)} x2={x(cut)} y1={0} y2={20} />}
          </svg>
        </div>
      ))}
      <Axis from={from} to={to} label={axisLabel} />
    </div>
  );
}

export interface PCell { key: string; state: string; consumption?: string | null; title?: string; href?: string }

export function PartitionStrip({ cells, label }: { cells: { key: string; state: string }[]; label: string }) {
  if (!cells.length) return <span class="faint">no partitions</span>;
  return (
    <span class="pstrip" role="img" aria-label={label}>
      {cells.slice().reverse().map(c => <i key={c.key} class={`p-${cellClass(c.state)}`} title={`${partitionLabel(c.key)} · ${status(c.state).label}`} />)}
    </span>
  );
}

export const cellClass = (state: string, consumption?: string | null) =>
  state === "materialized" && consumption === "confirmed" ? "consumed" : state === "materialized" && consumption === "held" ? "held"
    : ({ materialized: "materialized", completed_empty: "empty", failed: "failed", running: "running", held: "held", queued: "missing", missing: "missing" } as Record<string, string>)[state] ?? "missing";

export function PartitionGrid({ cells, onPick, selected }: { cells: PCell[]; onPick: (k: string) => void; selected?: string | null }) {
  return (
    <div class="pgrid" role="group" aria-label="Partitions, newest first">
      <div class="pgrid-row">
        {cells.map(c => (
          <button key={c.key} type="button" class={`pcell p-${cellClass(c.state, c.consumption)}${selected === c.key ? " sel" : ""}`}
            aria-label={`${partitionLabel(c.key)}: ${status(c.state).label}${c.consumption ? ", " + status(c.consumption).label : ""}`} title={c.title ?? `${partitionLabel(c.key)} · ${status(c.state).label}`}
            aria-pressed={selected === c.key} onClick={() => onPick(c.key)} />
        ))}
      </div>
    </div>
  );
}

export function PartitionMatrix({ rows, cols, cell, onPick, selected }: { rows: string[]; cols: string[]; cell: (r: string, c: string) => PCell | null; onPick: (k: string) => void; selected?: string | null }) {
  return (
    <div class="pmatrix-wrap">
      <table class="pmatrix-t">
        <caption class="sr-only">Partition matrix</caption>
        <thead><tr><th scope="col"><span class="sr-only">Row</span></th>{cols.map(c => <th scope="col" key={c} class="colh">{c}</th>)}</tr></thead>
        <tbody>
          {rows.map(r => (
            <tr key={r}>
              <th scope="row" class="rowh">{partitionLabel(r)}</th>
              {cols.map(c => {
                const x = cell(r, c);
                return (
                  <td key={c}>
                    {x ? <button type="button" class={`pcell wide p-${cellClass(x.state, x.consumption)}${selected === x.key ? " sel" : ""}`} aria-pressed={selected === x.key}
                      aria-label={`${partitionLabel(r)} ${c}: ${status(x.state).label}`} title={`${r} · ${c} · ${status(x.state).label}`} onClick={() => onPick(x.key)} />
                      : <span class="pcell wide p-missing" title={`${r} · ${c} · no record`} />}
                  </td>
                );
              })}
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  );
}

export function PartitionLegend() {
  return (
    <span class="legend">
      {[["materialized", "Materialized"], ["empty", "Empty (complete)"], ["failed", "Failed"], ["running", "Running"], ["held", "Held"], ["consumed", "Consumed"], ["missing", "Missing / queued"]].map(([c, l]) => <span key={c}><i class={`p-${c}`} />{l}</span>)}
    </span>
  );
}

/** Vertical bars (e.g. attempt durations), failed bars in red. */
export function Bars({ values, label, w = 640, h = 90, unit }: { values: { v: number; failed?: boolean; title: string; href?: string }[]; label: string; w?: number; h?: number; unit: (v: number) => string }) {
  if (!values.length) return <p class="empty-note">No values.</p>;
  const max = Math.max(...values.map(x => x.v)) || 1;
  const bw = w / values.length;
  return (
    <svg class="bars" viewBox={`0 0 ${w} ${h + 14}`} role="group" aria-label={`${label}; max ${unit(max)}`} preserveAspectRatio="none">
      <title>{label}</title>
      <line class="gridl" x1={0} x2={w} y1={h} y2={h} />
      {values.map((x, i) => {
        const bh = Math.max(1, (x.v / max) * (h - 4));
        const r = <rect class={`b${x.failed ? " fail" : ""}`} x={i * bw + bw * 0.15} y={h - bh} width={Math.max(1, bw * 0.7)} height={bh}><title>{x.title}</title></rect>;
        return x.href ? <a key={i} href={x.href} tabIndex={-1}>{r}</a> : <g key={i}>{r}</g>;
      })}
      <text class="axis-t" x={0} y={h + 12}>max {unit(max)}</text>
    </svg>
  );
}

/** Sequential single-hue heatmap with a legend in real units. */
export function Heatmap({ rows, cols, value, max, rowLabel, colLabel, unit, title }: {
  rows: { key: string; label: ComponentChildren }[]; cols: string[]; value: (r: string, c: string) => number | null; max: number;
  rowLabel: string; colLabel: (c: string) => string; unit: (v: number) => string; title: string;
}) {
  const level = (v: number | null) => (v == null || v <= 0 ? 0 : Math.min(5, 1 + Math.floor((v / (max || 1)) * 4.999)));
  return (
    <div class="heatmap">
      <table>
        <caption class="sr-only">{title}</caption>
        <thead><tr><th scope="col">{rowLabel}</th>{cols.map((c, i) => <th scope="col" key={c} class="colh">{i % 3 === 0 ? colLabel(c) : <span class="sr-only">{colLabel(c)}</span>}</th>)}</tr></thead>
        <tbody>
          {rows.map(r => (
            <tr key={r.key}>
              <th scope="row">{r.label}</th>
              {cols.map(c => { const v = value(r.key, c); return <td key={c} class={`hm hm-${level(v)}`} title={`${colLabel(c)} · ${v == null ? "no attempts" : unit(v)}`}><span class="sr-only">{v == null ? "0" : unit(v)}</span></td>; })}
            </tr>
          ))}
        </tbody>
      </table>
      <div class="legend hm-legend" aria-hidden="true">
        <span>0</span>{[1, 2, 3, 4, 5].map(l => <i key={l} class={`hm hm-${l}`} />)}<span>{unit(max)}</span>
      </div>
    </div>
  );
}

export { hue };
