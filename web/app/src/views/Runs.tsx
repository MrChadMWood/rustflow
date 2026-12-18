import { useEffect, useRef, useState } from "preact/hooks";
import { useApp } from "../app/context.ts";
import { href } from "../app/router.ts";
import { Bars } from "../components/charts.tsx";
import { VirtualList } from "../components/VirtualList.tsx";
import { ErrorBox, Head, Loading, NR, Partition, RefLink, St } from "../components/ui.tsx";
import { ago, count, duration, humanize, shortId } from "../model/format.ts";
import { status } from "../model/status.ts";
import type { Cursor, Run } from "../source/types.ts";

export function RunsView({ params }: { params: URLSearchParams }) {
  const app = useApp();
  const [rows, setRows] = useState<Run[]>([]);
  const [total, setTotal] = useState<number | null>(null);
  const [error, setError] = useState<Error | null>(null);
  const [absent, setAbsent] = useState(false);
  const next = useRef<Cursor | null | undefined>(undefined);
  const busy = useRef(false);
  const loadMore = async () => {
    if (busy.current || next.current === null) return;
    busy.current = true;
    try {
      const p = await app.src.list<Run>("runs", next.current ? { cursor: next.current } : undefined);
      if (!p) { setAbsent(true); next.current = null; return; }
      next.current = p.page.next;
      setTotal(p.page.total);
      setRows(r => [...r, ...p.data]);
    } catch (e) { setError(e as Error); next.current = null; } finally { busy.current = false; }
  };
  useEffect(() => { void loadMore(); }, []);
  const job = params.get("job"), st = params.get("status");
  const set = (k: string, v: string) => { const p = new URLSearchParams(params); if (v) p.set(k, v); else p.delete(k); location.hash = href.runs(Object.fromEntries(p)); };
  const shown = rows.filter(r => (!job || r.job === job) && (!st || r.status === st));
  const jobs = [...new Set(rows.map(r => r.job).filter((x): x is string => !!x))].sort();
  const statuses = [...new Set(rows.map(r => r.status).filter((x): x is string => !!x))].sort();
  const loadAll = async () => { while (next.current) await loadMore(); };
  const timed = shown.filter(r => r.duration_ms != null).slice(0, 80).reverse();
  return (
    <>
      <Head crumbs={[[app.root.namespace, href.overview()], ["Runs"]]} title="Runs" sub="Runs in the export window, newest first as exported." />
      {error && <ErrorBox error={error} />}
      {absent ? <p>Runs are <NR kind="not exported" /> in this export.</p> : total == null ? <Loading what="Reading runs" /> : (
        <>
          <div class="filterbar">
            <label>Job <select value={job ?? ""} onChange={e => set("job", (e.target as HTMLSelectElement).value)}><option value="">All jobs</option>{jobs.map(j => <option key={j} value={j}>{j}</option>)}</select></label>
            <label>Status <select value={st ?? ""} onChange={e => set("status", (e.target as HTMLSelectElement).value)}><option value="">All statuses</option>{statuses.map(s => <option key={s} value={s}>{status(s).label}</option>)}</select></label>
            <span class="muted" role="status">{count(shown.length)} shown · {count(rows.length)} of {count(total)} loaded{(job || st) && rows.length < total ? " (filters apply to loaded runs)" : ""}</span>
            {rows.length < total && <button class="btn" type="button" onClick={() => void loadAll()}>Load all {count(total)}</button>}
          </div>
          {timed.length > 1 && (
            <div class="card section"><header><h2>Duration of the latest runs</h2><div class="aside faint">failed runs in red</div></header><div class="body">
              <Bars values={timed.map(r => ({ v: r.duration_ms!, failed: r.status === "failed", title: `${r.id} · ${status(r.status).label} · ${duration(r.duration_ms)}`, href: href.run(r.id, r.deployment.id) }))} label="Run durations, oldest to newest" unit={v => duration(v)!} />
            </div></div>
          )}
          {!rows.some(r => r.status) && rows.length > 0 && <p class="gap-note">This export records accepted receipts only: run status, trigger and instants are not evaluated.</p>}
          <div class="card section">
            <VirtualList items={shown} rowHeight={40} label="Runs" onNearEnd={() => void loadMore()}
              header={<><span role="columnheader" class="r-st">Status</span><span role="columnheader" class="r-id">Run</span><span role="columnheader" class="r-job">Job</span><span role="columnheader" class="r-trig">Trigger</span><span role="columnheader" class="r-part">Partition</span><span role="columnheader" class="r-start">Started</span><span role="columnheader" class="r-dur">Duration</span><span role="columnheader" class="r-n">Tasks</span><span role="columnheader" class="r-f">Failed / retried</span></>}
              render={r => <RunRow r={r} />} />
          </div>
        </>
      )}
    </>
  );
}

function RunRow({ r }: { r: Run }) {
  const { cut } = useApp();
  const c = r.counts ?? {};
  return (
    <>
      <span role="cell" class="r-st">{r.status ? <St code={r.status} /> : <NR kind="not evaluated" title={r.coverage ? `Coverage: ${humanize(r.coverage)}` : undefined} />}</span>
      <span role="cell" class="r-id"><a class="link mono" href={href.run(r.id, r.deployment.id)} title={r.id}>{shortId(r.id, 22)}</a></span>
      <span role="cell" class="r-job">{r.job ? <a class="link" href={href.runs({ job: r.job })}>{r.job}</a> : <NR />}</span>
      <span role="cell" class="r-trig">{r.trigger ? <>{humanize(r.trigger.kind ?? "")}{r.trigger.actor ? ` · ${r.trigger.actor}` : ""}{r.trigger.source?.id ? <span class="faint"> · {r.trigger.source.id}</span> : null}</> : <NR />}</span>
      <span role="cell" class="r-part">{r.partition_key !== undefined ? <Partition k={r.partition_key} /> : <NR />}</span>
      <span role="cell" class="r-start num">{r.started_at ? <span title={r.started_at}>{ago(r.started_at, cut)}</span> : <NR />}</span>
      <span role="cell" class="r-dur num">{r.duration_ms != null ? duration(r.duration_ms) : r.status === "running" ? "running" : <NR />}</span>
      <span role="cell" class="r-n num">{c.invocations ?? c.tasks ?? <NR />}</span>
      <span role="cell" class="r-f num">{c.failed != null ? <>{c.failed ? <span class="fail-ink">{c.failed}</span> : 0} / {c.retried ?? 0}</> : <NR />}</span>
    </>
  );
}

export { RefLink };
