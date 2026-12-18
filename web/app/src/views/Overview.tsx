import { useApp, useAsync } from "../app/context.ts";
import { href, refHref } from "../app/router.ts";
import { Swimlane } from "../components/charts.tsx";
import { AssetName, Card, Head, NR, RefLink, Show, Spark, St, Stat } from "../components/ui.tsx";
import * as data from "../model/data.ts";
import { ago, clock, count, dateTime, duration, ms, pct } from "../model/format.ts";
import { hue, PLACEMENT_REASON, status } from "../model/status.ts";
import type { AssetStatusRow, Attempt, Run, Worker } from "../source/types.ts";
import { workerState } from "./Cluster.tsx";

const HEALTH_RANK: Record<string, number> = { held: 0, failed: 1, check_failed: 2, running: 3, check_warning: 4, unknown: 5, healthy: 6, observed: 7 };

export function OverviewView() {
  const app = useApp();
  const { cut, root } = app;
  const a = useAsync(async () => {
    // Bounded reads only (design §10): newest run pages, daily rollups, the
    // worst-first head of asset status, holds, open work, workers.
    const [runs, daily, holds, open, assets, workers, autos] = await Promise.all([
      data.recentRuns(app, 1000), data.runDaily(app), data.holds(app), data.openWork(app),
      data.assetStatusTop(app), data.workers(app), data.automations(app),
    ]);
    return { runs, daily, holds, open, assets, workers, autos };
  }, []);
  return (
    <>
      <Head crumbs={[[root.namespace]]} title="Overview" sub={<>Everything below is as of the export cut <b>{dateTime(root.captured_at)}</b>. Republish the export to see newer state.</>} />
      <Show a={a} what="Reading the export">{d => {
        const days = data.windowDays(cut);
        const runs = d.runs?.rows ?? [];
        const timed = runs.filter(r => r.created_at);
        const last24 = timed.filter(r => cut - ms(r.created_at)! < 86400000);
        const failed24 = last24.filter(r => r.status === "failed").length;
        const perDay = days.map(day => d.daily.data.filter(x => x.day === day).reduce((s, x) => s + x.runs, 0));
        const ok = d.daily.data.reduce((s, x) => s + (x.by_status.succeeded ?? 0), 0);
        const fin = d.daily.data.reduce((s, x) => s + (x.finished ?? 0), 0);
        const okRate = days.map(day => { const xs = d.daily.data.filter(x => x.day === day); const f = xs.reduce((s, x) => s + (x.finished ?? 0), 0); return f ? xs.reduce((s, x) => s + (x.by_status.succeeded ?? 0), 0) / f * 100 : null; });
        const qwToday = d.daily.data.filter(x => x.day === days[days.length - 1]).map(x => x.queue_wait_p95_ms).filter((x): x is number => x != null);
        const qwSeries = days.map(day => { const xs = d.daily.data.filter(x => x.day === day).map(x => x.queue_wait_p95_ms).filter((x): x is number => x != null); return xs.length ? Math.max(...xs) : null; });
        const openHolds = d.holds?.rows.filter(h => h.state === "open") ?? null;
        const queued = d.open.data.filter(x => ["queued", "blocked", "waiting", "ready"].includes(x.status));
        return (
          <>
            <div class="grid g-4">
              <Stat label="Runs · last 24h" value={timed.length ? count(last24.length) : <NR />} small={timed.length ? `${failed24} failed` : undefined}
                foot={d.daily.origin === "unavailable" ? d.daily.reason : "14-day trend, runs per day"}>
                {d.daily.data.length > 0 && <Spark values={perDay} w={220} h={26} label="Runs per day, last 14 days" />}
              </Stat>
              <Stat label="Run success · 14d" value={fin ? pct(ok, fin) : <NR />} foot={fin ? "Finished runs that succeeded, per day" : "Run status and instants are not recorded in this export"}>
                {fin > 0 && <Spark values={okRate} w={220} h={26} label="Run success rate per day" />}
              </Stat>
              <Stat label="Queue wait p95 · today" value={qwToday.length ? duration(Math.max(...qwToday)) : <NR />}
                small={d.open.origin !== "unavailable" ? `${queued.length} waiting now` : undefined}
                foot={qwSeries.some(x => x != null) ? "Ready → claimed, slowest job" : "Attempt queue wait is not recorded in this export"}>
                {qwSeries.some(x => x != null) && <Spark values={qwSeries} w={220} h={26} label="Queue wait p95 per day" />}
              </Stat>
              <Stat label="Open recovery holds" value={openHolds ? <span class={openHolds.length ? "held-ink" : ""}>{openHolds.length}</span> : <NR kind="not evaluated" />}
                small={openHolds && openHolds.length ? `blocking ${d.open.data.filter(x => x.status === "blocked").length} tasks` : undefined}
                foot={openHolds ? <a class="link" href={href.recovery()}>Review holds →</a> : "Recovery holds are not evaluated in this export"} />
            </div>
            <div class="grid g-main section">
              <Card title="Runs by job · last 24 hours" aside={<Legend />} flush>
                {last24.length ? <JobLanes runs={last24} cut={cut} /> : <p class="empty-note pad">{timed.length ? "No runs started in the 24 hours before the cut." : <>Run start times are <NR /> in this export, so runs cannot be placed on a timeline. <a class="link" href={href.runs()}>Open the run list →</a></>}</p>}
              </Card>
              <Card title="Needs attention" aside={null} flush>
                <Attention holds={openHolds} queued={queued} assets={d.assets.data} workers={d.workers?.rows ?? null} autos={d.autos?.rows ?? null} cut={cut} openOrigin={d.open.origin} openReason={d.open.reason} />
              </Card>
            </div>
            <div class="grid g-2 section">
              <Card title="Assets" aside={<a class="link" href={href.catalog()}>Open catalog →</a>} flush>
                <AssetTable rows={d.assets.data} total={root.collections.assets?.total ?? d.assets.data.length} cut={cut} reason={d.assets.reason} />
              </Card>
              <Card title="Workers" aside={<a class="link" href={href.cluster()}>Open cluster →</a>} flush>
                {d.workers ? <WorkerTable workers={d.workers.rows} cut={cut} /> : <p class="empty-note pad">Workers are <NR kind="not exported" /> in this export.</p>}
              </Card>
            </div>
          </>
        );
      }}</Show>
    </>
  );
}

function Legend() {
  return <span class="legend">{["succeeded", "failed", "running", "queued"].map(s => <span key={s}><i class={`sw-${hue(s)}`} />{status(s).label}</span>)}</span>;
}

function JobLanes({ runs, cut }: { runs: Run[]; cut: number }) {
  const jobs = [...new Set(runs.map(r => r.job ?? "job not recorded"))].sort();
  const from = cut - 86400000;
  return (
    <Swimlane from={from} to={cut} cut={cut} lanes={jobs.slice(0, 40).map(j => ({
      key: j, label: j, href: href.runs({ job: j }),
      segs: runs.filter(r => (r.job ?? "job not recorded") === j).map(r => ({
        start: Math.max(ms(r.started_at ?? r.created_at)!, from), end: ms(r.finished_at) ?? cut, hue: hue(r.status),
        title: `${r.id} · ${status(r.status).label} · ${duration(r.duration_ms) ?? "running"} · started ${clock(r.started_at) ?? "?"} UTC`, href: href.run(r.id, r.deployment.id),
      })),
    }))} />
  );
}

function Attention({ holds, queued, assets, workers, autos, cut, openOrigin, openReason }: {
  holds: { id: string; reason?: string; summary?: string | null; scope: { asset?: { id?: string } }; opened_at?: string | null; pending_inputs?: unknown[] | null }[] | null;
  queued: Attempt[]; assets: AssetStatusRow[]; workers: Worker[] | null; autos: { id: string; enabled?: boolean | null; next_due_at?: string | null }[] | null;
  cut: number; openOrigin: string; openReason?: string;
}) {
  const items: { icon: string; tone: string; title: preact.ComponentChildren; detail: preact.ComponentChildren; to: string }[] = [];
  for (const h of holds ?? []) items.push({ icon: "lock", tone: "held", to: href.recovery(), title: <>Recovery hold on {h.scope.asset?.id ?? "a protected scope"}</>, detail: <>{h.summary ?? h.reason} {h.pending_inputs?.length ? `${h.pending_inputs.length} pending input${h.pending_inputs.length === 1 ? "" : "s"} wait. ` : ""}Opened {ago(h.opened_at, cut) ?? "at an unrecorded time"}.</> });
  for (const q of queued.filter(x => x.placement).slice(0, 5)) items.push({ icon: "queued", tone: "warn", to: refHref(q.invocation)!, title: <>{q.invocation.task} {q.status === "blocked" ? "blocked" : "waiting"}: {PLACEMENT_REASON[q.placement!.reason] ?? q.placement!.reason}</>, detail: q.placement!.summary ?? "" });
  for (const a of assets.filter(x => x.health === "failed" || x.health === "check_failed" || x.health === "check_warning").slice(0, 6)) items.push({ icon: a.health === "check_warning" ? "warn" : "fail", tone: a.health === "check_warning" ? "warn" : "fail", to: href.asset(a.asset.id!, a.health === "failed" ? "partitions" : "checks"), title: <>{a.asset.id}: {status(a.health).label.toLowerCase()}</>, detail: a.reason?.summary ?? "" });
  for (const w of (workers ?? []).filter(w => ["stale", "draining"].includes(workerState(w, cut)))) items.push({ icon: "warn", tone: "warn", to: href.worker(w.id, w.deployment.id), title: <>{w.logical_id ?? w.id} {workerState(w, cut) === "stale" ? "heartbeat stale" : "draining"}</>, detail: workerState(w, cut) === "stale" ? <>Last heartbeat {ago(w.last_heartbeat_at, cut)}.</> : "Admits no new work; claimed work keeps its claim." });
  for (const s of (autos ?? []).filter(x => x.enabled && x.next_due_at && ms(x.next_due_at)! < cut)) items.push({ icon: "warn", tone: "warn", to: href.automation({ a: s.id }), title: <>{s.id} is late</>, detail: <>Was due {ago(s.next_due_at, cut)}.</> });
  const gaps: string[] = [];
  if (!holds) gaps.push("recovery holds");
  if (openOrigin === "unavailable") gaps.push("queued or running work");
  if (!workers) gaps.push("worker state");
  return (
    <>
      {items.length ? (
        <ul class="attn">
          {items.map((it, i) => (
            <li key={i}><i class={`ico ico-${it.icon} tone-${it.tone}`} aria-hidden="true" /><div><a class="t link" href={it.to}>{it.title}</a><div class="d">{it.detail}</div></div></li>
          ))}
        </ul>
      ) : <p class="empty-note pad">Nothing that this export evaluates needs attention.</p>}
      {gaps.length > 0 && <p class="gap-note pad">Not evaluated by this export: {gaps.join(", ")}.{openReason ? " " + openReason : ""}</p>}
    </>
  );
}

function AssetTable({ rows, total, cut, reason }: { rows: AssetStatusRow[]; total: number; cut: number; reason?: string }) {
  if (!rows.length) return <p class="empty-note pad">{reason ?? "No assets in this export."}</p>;
  const sorted = rows.slice().sort((a, b) => (HEALTH_RANK[a.health] ?? 9) - (HEALTH_RANK[b.health] ?? 9) || (a.asset.id! < b.asset.id! ? -1 : 1)).slice(0, 12);
  return (
    <table>
      <caption class="sr-only">Assets by health, worst first</caption>
      <thead><tr><th scope="col">Asset</th><th scope="col">Health</th><th scope="col">Last materialized</th></tr></thead>
      <tbody>
        {sorted.map(r => (
          <tr key={r.asset.id}>
            <td><a class="link" href={href.asset(r.asset.id!)}><AssetName id={r.asset.id!} /></a></td>
            <td><St code={r.health} title={r.reason?.summary ?? undefined} /></td>
            <td class="num muted">{r.latest_accepted_at ? ago(r.latest_accepted_at, cut) : r.partition_counts ? <NR /> : <NR kind="none" />}</td>
          </tr>
        ))}
      </tbody>
      {total > sorted.length && <tfoot><tr><td colSpan={3} class="muted">{(total - sorted.length).toLocaleString("en-US")} more in the catalog</td></tr></tfoot>}
    </table>
  );
}

function WorkerTable({ workers, cut }: { workers: Worker[]; cut: number }) {
  const shown = workers.slice(0, 12);
  return (
    <table>
      <caption class="sr-only">Workers</caption>
      <thead><tr><th scope="col">Worker</th><th scope="col">State</th><th scope="col" class="r">Slots</th><th scope="col">Last heartbeat</th></tr></thead>
      <tbody>
        {shown.map(w => (
          <tr key={w.id}>
            <td><RefLink r={{ type: "worker", id: w.id, deployment: w.deployment.id }} label={w.logical_id ?? undefined} /></td>
            <td><St code={workerState(w, cut)} /></td>
            <td class="r num">{w.capacity?.slots ?? <NR />}</td>
            <td class="num muted">{w.last_heartbeat_at ? ago(w.last_heartbeat_at, cut) : <NR />}</td>
          </tr>
        ))}
      </tbody>
      {workers.length > 12 && <tfoot><tr><td colSpan={4} class="muted">{workers.length - 12} more on the cluster page</td></tr></tfoot>}
    </table>
  );
}

