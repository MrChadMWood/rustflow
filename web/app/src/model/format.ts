// Formatting. Every relative time is measured from the export cut, never
// from the wall clock. Missing values return null so views can render an
// explicit "not recorded" state instead of a default.

export const ms = (iso: string | null | undefined): number | null => (iso ? Date.parse(iso) : null);

export function duration(v: number | null | undefined): string | null {
  if (v == null) return null;
  const s = v / 1000;
  if (s < 1) return `${Math.round(v)}ms`;
  if (s < 10) return `${s.toFixed(1)}s`;
  if (s < 59.5) return `${Math.round(s)}s`;
  if (s < 3570) { const r = Math.round(s); return `${Math.floor(r / 60)}m ${String(r % 60).padStart(2, "0")}s`; }
  const m = Math.round(s / 60);
  if (m < 48 * 60) return `${Math.floor(m / 60)}h ${String(m % 60).padStart(2, "0")}m`;
  return `${Math.floor(m / 1440)}d ${Math.floor((m % 1440) / 60)}h`;
}

export function ago(iso: string | null | undefined, cut: number): string | null {
  const t = ms(iso);
  if (t == null) return null;
  const s = (cut - t) / 1000;
  if (s < 0) return "in " + (duration(-s * 1000) ?? "");
  if (s < 60) return "<1m before cut";
  return duration(s * 1000)!.replace(/ \d+s$/, "") + " before cut";
}

export const dateTime = (iso: string | null | undefined): string | null =>
  iso ? iso.slice(0, 10) + " " + iso.slice(11, 19) + " UTC" : null;
export const clock = (iso: string | null | undefined): string | null => (iso ? iso.slice(11, 16) : null);
export const day = (iso: string | null | undefined): string | null => (iso ? iso.slice(0, 10) : null);

export function pct(a: number, b: number): string | null {
  if (!b) return null;
  const v = (100 * a) / b;
  return (v > 0 && v < 1) || (v > 99 && v < 100) ? v.toFixed(1) + "%" : Math.round(v) + "%";
}

export function bytes(v: number | null | undefined): string | null {
  if (v == null) return null;
  const u = ["B", "KiB", "MiB", "GiB", "TiB"];
  let x = v, i = 0;
  while (x >= 1024 && i < u.length - 1) { x /= 1024; i++; }
  return `${x < 10 && i ? x.toFixed(1) : Math.round(x)} ${u[i]}`;
}

export const count = (n: number | null | undefined): string | null => (n == null ? null : n.toLocaleString("en-US"));

/** Shorten an opaque identifier for display; the full value stays in the title. */
export function shortId(id: string, keep = 12): string {
  if (id.length <= keep + 4) return id;
  const colon = id.lastIndexOf(":");
  if (colon > 0 && colon < id.length - 8) return id.slice(0, colon + 1) + id.slice(colon + 1, colon + 9) + "…";
  return id.slice(0, keep) + "…";
}

/** Native partition keys are rendered as-is, except civil-day keys get their date. */
export function partitionLabel(key: string | null | undefined): string | null {
  if (key == null) return null;
  const m = /^civil-day:(-?[0-9]+)$/.exec(key);
  if (m) {
    const d = new Date(Number(m[1]) * 1000);
    if (!Number.isNaN(d.getTime())) return d.toISOString().slice(0, 10);
  }
  return key;
}

export const humanize = (code: string): string => code.replace(/_/g, " ");
