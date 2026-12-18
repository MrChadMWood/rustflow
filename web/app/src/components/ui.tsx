import type { ComponentChildren, JSX } from "preact";
import { useState } from "preact/hooks";
import { refHref } from "../app/router.ts";
import type { Async } from "../app/context.ts";
import { partitionLabel, shortId } from "../model/format.ts";
import { status } from "../model/status.ts";
import type { Ref } from "../source/types.ts";

export function St({ code, label, title }: { code: string | null | undefined; label?: string; title?: string }) {
  const s = status(code);
  return (
    <span class={`st st-${s.cls}`} title={title}>
      <i class={`ico ico-${s.icon}`} aria-hidden="true" />
      {label ?? s.label}
    </span>
  );
}

/** Explicit absence: never a default value. `kind` distinguishes the reason. */
export function NR({ kind = "not recorded", title }: { kind?: "not recorded" | "not exported" | "not evaluated" | "none" | "unknown"; title?: string }) {
  return <span class={`nr nr-${kind.replace(" ", "-")}`} title={title ?? nrTitle[kind]}>{kind}</span>;
}
const nrTitle: Record<string, string> = {
  "not recorded": "RustFlow does not record this value in this export.",
  "not exported": "This export does not include this data.",
  "not evaluated": "This export did not evaluate this domain for its cut.",
  none: "Known to be none.",
  unknown: "Not known in this export.",
};

/** Render a value, or an explicit not-recorded marker when it is null/undefined. */
export function V({ v, nr = "not recorded", mono }: { v: ComponentChildren | null | undefined; nr?: Parameters<typeof NR>[0]["kind"]; mono?: boolean }) {
  if (v === null || v === undefined || v === "") return <NR kind={nr} />;
  return mono ? <span class="mono">{v}</span> : <>{v}</>;
}

export function RefLink({ r, label, mono = true }: { r: Ref | null | undefined; label?: string; mono?: boolean }) {
  if (!r) return <NR kind="unknown" />;
  const text = label ?? (r.type === "invocation" ? r.task! : r.type === "asset" ? r.id! : shortId(r.id ?? ""));
  const h = refHref(r);
  const full = r.type === "invocation" ? `${r.task} (run ${r.run})` : r.id;
  return h ? <a class={`link${mono && r.type !== "asset" ? " mono" : ""}`} href={h} title={full}>{text}</a> : <span class="mono" title={full}>{text}</span>;
}

export function AssetName({ id }: { id: string }) {
  const i = Math.max(id.lastIndexOf("."), id.lastIndexOf(":"));
  if (i <= 0 || id.startsWith("asset_binding:")) return <span class="asset-key">{shortId(id, 28)}</span>;
  return <span class="asset-key"><span class="ns">{id.slice(0, i + 1)}</span>{id.slice(i + 1)}</span>;
}

export function Partition({ k }: { k: string | null | undefined }) {
  if (k == null) return <span class="faint">whole asset</span>;
  const label = partitionLabel(k);
  return <span class="mono" title={k}>{label}</span>;
}

export function Copy({ cmd, label }: { cmd: string; label?: string }) {
  const [done, setDone] = useState(false);
  return (
    <span class="copy-cmd">
      <code tabIndex={0}>{cmd}</code>
      <button class="btn" type="button" aria-label={`Copy command: ${cmd}`} title="Copy. A static export cannot act; run this on an authorized host."
        onClick={() => { void navigator.clipboard?.writeText(cmd).then(() => { setDone(true); setTimeout(() => setDone(false), 1500); }, () => {}); }}>
        {done ? "Copied" : label ?? "Copy"}
      </button>
      <span class="sr-only" aria-live="polite">{done ? "Command copied" : ""}</span>
    </span>
  );
}

export function Card({ title, aside, children, flush, class: cls, id }: { title?: ComponentChildren; aside?: ComponentChildren; children: ComponentChildren; flush?: boolean; class?: string; id?: string }) {
  return (
    <section class={`card ${cls ?? ""}`} aria-labelledby={id && title ? id + "-h" : undefined}>
      {title && <header><h2 id={id ? id + "-h" : undefined}>{title}</h2>{aside && <div class="aside">{aside}</div>}</header>}
      <div class={`body${flush ? " flush" : ""}`}>{children}</div>
    </section>
  );
}

export function Stat({ label, value, small, foot, children }: { label: string; value: ComponentChildren; small?: ComponentChildren; foot?: ComponentChildren; children?: ComponentChildren }) {
  return (
    <div class="card stat">
      <div class="label">{label}</div>
      <div class="value">{value}{small != null && <small>{small}</small>}</div>
      {children}
      {foot && <div class="foot">{foot}</div>}
    </div>
  );
}

export function Head({ crumbs, title, sub, actions }: { crumbs?: [string, string?][]; title: ComponentChildren; sub?: ComponentChildren; actions?: ComponentChildren }) {
  return (
    <>
      {crumbs && (
        <nav class="crumbs" aria-label="Breadcrumb">
          {crumbs.map(([t, h], i) => (h ? <span key={i}><a href={h}>{t}</a><span aria-hidden="true"> /</span></span> : <span key={i}>{t}</span>))}
        </nav>
      )}
      <div class="page-head">
        <div><h1>{title}</h1>{sub && <p class="sub">{sub}</p>}</div>
        {actions && <div class="actions">{actions}</div>}
      </div>
    </>
  );
}

export function Tabs({ tabs, current }: { tabs: { id: string; label: string; href: string; n?: number | null }[]; current: string }) {
  return (
    <nav class="tabs" aria-label="Sections">
      {tabs.map(t => (
        <a key={t.id} href={t.href} aria-current={t.id === current ? "page" : undefined}>
          {t.label}{t.n != null && <span class="n">{t.n}</span>}
        </a>
      ))}
    </nav>
  );
}

export function KV({ rows }: { rows: [string, ComponentChildren][] }) {
  return (
    <dl class="kv">
      {rows.map(([k, v]) => [<dt key={k + "t"}>{k}</dt>, <dd key={k + "d"}>{v}</dd>])}
    </dl>
  );
}

export function Callout({ kind, title, children }: { kind: "held" | "fail" | "warn" | "info"; title: ComponentChildren; children?: ComponentChildren }) {
  const icon = { held: "lock", fail: "fail", warn: "warn", info: "info" }[kind];
  return (
    <div class={`callout ${kind}`} role={kind === "info" ? undefined : "note"}>
      <i class={`ico ico-${icon}`} aria-hidden="true" />
      <div><b>{title}</b>{children && <div>{children}</div>}</div>
    </div>
  );
}

export function Loading({ what = "Loading" }: { what?: string }) {
  return <p class="loading" role="status">{what}…</p>;
}

export function ErrorBox({ error }: { error: Error }) {
  return <Callout kind="fail" title="This view could not be read from the export">{error.message}</Callout>;
}

export function Empty({ children }: { children: ComponentChildren }) {
  return <p class="empty-note">{children}</p>;
}

/** Render an Async with standard loading/error states. */
export function Show<T>({ a, children, what }: { a: Async<T>; children: (v: T) => JSX.Element | JSX.Element[] | null; what?: string }) {
  if (a.state === "loading") return <Loading what={what} />;
  if (a.state === "error") return <ErrorBox error={a.error} />;
  return <>{children(a.value)}</>;
}

export function Spark({ values, label, w = 120, h = 24 }: { values: (number | null)[]; label: string; w?: number; h?: number }) {
  const pts = values.map((v, i) => [i, v] as const).filter((p): p is readonly [number, number] => p[1] != null);
  if (pts.length < 2) return <span class="faint spark-empty" title={label}>{pts.length ? "1 point" : "no data"}</span>;
  const max = Math.max(...pts.map(p => p[1])) || 1;
  const n = values.length - 1 || 1;
  const xy = pts.map(([i, v]) => [(i / n) * (w - 4) + 2, h - 3 - (v / max) * (h - 6)]);
  const d = "M" + xy.map(p => p[0].toFixed(1) + "," + p[1].toFixed(1)).join("L");
  const last = xy[xy.length - 1];
  return (
    <svg class="spark" width={w} height={h} viewBox={`0 0 ${w} ${h}`} role="img" aria-label={label}>
      <title>{label}</title>
      <path class="ar" d={`${d}L${last[0]},${h}L${xy[0][0]},${h}Z`} />
      <path class="ln" d={d} />
      <circle cx={last[0]} cy={last[1]} r="2" class="dot" />
    </svg>
  );
}

/** A horizontal proportion bar (CSSOM width, no inline style strings). */
export function Meter({ value, max, label, hueVar = "seq-3" }: { value: number; max: number; label: string; hueVar?: string }) {
  const p = max > 0 ? Math.min(100, (value / max) * 100) : 0;
  return (
    <span class="meter" role="img" aria-label={label} title={label}>
      <i style={{ width: `${p}%`, background: `var(--${hueVar})` }} />
    </span>
  );
}
