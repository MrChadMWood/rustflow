import { useApp, useAsync, type App } from "../app/context.ts";
import { href } from "../app/router.ts";
import { Heatmap, Swimlane, type Lane } from "../components/charts.tsx";
import { Card, Empty, Head, NR, RefLink, Show, St } from "../components/ui.tsx";
import * as data from "../model/data.ts";
import { ago, bytes, count, duration, ms, shortId } from "../model/format.ts";
import { hue, PLACEMENT_REASON, status } from "../model/status.ts";
import type { Attempt, Worker } from "../source/types.ts";

const STALE_MS = 60_000;

/** Display state of a worker at the cut: admission, else stale/unknown from heartbeat. */
export function workerState(w: Worker, cut: number): string {
  if (w.admission === "draining" || w.admission === "stopped") return w.admission;
  if (!w.last_heartbeat_at) return "unknown";
  if (cut - Date.parse(w.last_heartbeat_at) > STALE_MS) return "stale";
  return w.admission ?? "unknown";
}

async function loadCluster(app: App) {
  const [ws, hourly, open] = await Promise.all([data.workers(app), data.workerHourly(app), data.openWork(app)]);
  return { ws, hourly, open };
}

const hourKey = (t: number) => new Date(Math.floor(t / 3600e3) * 3600e3).toISOString().slice(0, 13) + ":00:00Z";

export function ClusterView() {
  const app = useApp();
  const a = useAsync(() => loadCluster(app), []);
  return (
    <>
      <Head crumbs={[[app.root.namespace, href.overview()], ["Cluster"]]} title="Cluster" sub="Workers, who ran what, utilization and placement, as of the export cut." />
      <Show a={a} what="Reading workers">{d => {
        if (!d.ws) return <p>Workers are <NR kind="not exported" /> in this export.</p>;
        if (!d.ws.rows.length) return <Empty>No workers are recorded in this export.</Empty>;
        return <ClusterBody d={d} />;
      }}</Show>
    </>
  );
}

function ClusterBody({ d }: { d: Awaited<ReturnType<typeof loadCluster>> }) {
  const { cut } = useApp();
  const ws = d.ws!.rows.slice().sort((a, b) => (a.logical_id ?? a.id).localeCompare(b.logical_id ?? b.id));
  const byWorker = new Map<string, number>();
  const cols: string[] = [];
  for (let h = 23; h >= 0; h--) cols.push(hourKey(cut - h * 3600e3));
  let max = 0;
  const util = new Map<string, number>();
  for (const r of d.hourly.data) {
    const slots = ws.find(w => w.id === r.worker.id)?.capacity?.slots ?? 1;
    const u = r.busy_slot_ms / (3600e3 * slots);
    util.set(r.worker.id + "|" + r.hour, u);
    byWorker.set(r.worker.id!, (byWorker.get(r.worker.id!) ?? 0) + (r.attempts ?? 0));
    if (u > max) max = u;
  }
  const waiting = d.open.data.filter(a => a.placement);
  return (
    <>
      <div class="grid g-auto">
        {ws.map(w => {
          const st = workerState(w, cut);
          const recent = cols.slice(-6).map(c => util.get(w.id + "|" + c) ?? null);
          const avg = recent.filter((x): x is number => x != null);
          return (
            <a key={w.id} class={`node-card tone-${hue(st)}`} href={href.worker(w.id, w.deployment.id)}>
              <div class="nc-head"><b class="mono">{w.logical_id ?? shortId(w.id, 14)}</b> <St code={st} /></div>
              <div class="faint">{w.host?.name ?? <NR />}{w.pools?.length ? " · " + w.pools.join(", ") : ""}</div>
              <dl class="nc-kv">
                <div><dt>Slots</dt><dd>{w.capacity?.slots ?? <NR />}</dd></div>
                <div><dt>Heartbeat</dt><dd>{w.last_heartbeat_at ? ago(w.last_heartbeat_at, cut) : <NR />}</dd></div>
                <div><dt>Busy 6 h</dt><dd>{avg.length ? Math.round((avg.reduce((s, x) => s + x, 0) / 6) * 100) + "%" : <NR />}</dd></div>
                <div><dt>Memory</dt><dd>{bytes(w.host?.memory_bytes) ?? <NR />}</dd></div>
              </dl>
              {w.task_groups && <div class="pill-row">{w.task_groups.map(g => <span class="tag" key={g}>{g}</span>)}</div>}
            </a>
          );
        })}
      </div>
      <WhoRanWhat ws={ws} />
      <Card title="Utilization · last 24 h" class="section" aside={d.hourly.origin !== "exported" ? <span class="faint">{d.hourly.origin === "client" ? "derived in browser" : "unavailable"}</span> : "busy slot-time ÷ capacity"}>
        {d.hourly.data.length ? (
          <Heatmap title="Worker utilization per hour" rows={ws.map(w => ({ key: w.id, label: <a class="link mono" href={href.worker(w.id, w.deployment.id)}>{w.logical_id ?? shortId(w.id, 12)}</a> }))}
            cols={cols} value={(r, c) => util.get(r + "|" + c) ?? null} max={Math.max(max, 0.01)} rowLabel="Worker" colLabel={c => c.slice(11, 16)} unit={v => Math.round(v * 100) + "%"} />
        ) : <p>{d.hourly.reason ?? "Utilization is not recorded in this export."}</p>}
      </Card>
      <Card title={`Waiting work · ${count(d.open.data.length)}`} class="section" flush>
        {d.open.origin === "unavailable" ? <p class="pad">{d.open.reason}</p> : !d.open.data.length ? <p class="empty-note pad">No queued or waiting attempts at the cut.</p> : (
          <table>
            <thead><tr><th scope="col">Task</th><th scope="col">Status</th><th scope="col">Waiting since</th><th scope="col">Why</th></tr></thead>
            <tbody>{d.open.data.slice(0, 100).map(a => (
              <tr key={a.id}>
                <td><a class="link mono" href={href.run(a.invocation.run, a.invocation.deployment, { attempt: a.id })}>{a.invocation.task}</a></td>
                <td><St code={a.status} /></td>
                <td class="num muted">{a.ready_at ? ago(a.ready_at, cut) : <NR />}</td>
                <td>{a.placement ? <>{PLACEMENT_REASON[a.placement.reason] ?? `Other: ${a.placement.reason}`}{a.placement.summary ? <div class="faint">{a.placement.summary}</div> : null}</> : <NR kind="not exported" />}</td>
              </tr>
            ))}</tbody>
          </table>
        )}
        {d.open.data.length > 0 && !waiting.length && <p class="gap-note pad">No placement explanations are exported for waiting work.</p>}
      </Card>
    </>
  );
}

function WhoRanWhat({ ws }: { ws: Worker[] }) {
  const app = useApp();
  const from = app.cut - 6 * 3600e3;
  const a = useAsync(async () => {
    const out = new Map<string, Attempt[]>();
    await Promise.all(ws.slice(0, 40).map(async w => {
      const p = await app.src.related<Attempt>(w, "attempts");
      out.set(w.id, p ? p.data : []);
    }));
    return out;
  }, [ws]);
  return (
    <Card title="Who ran what · last 6 h" class="section">
      <Show a={a} what="Reading attempts per worker">{m => {
        const timed = [...m.values()].some(xs => xs.some(x => x.started_at));
        if (!timed) return <p class="gap-note">Attempt start and finish instants are not recorded in this export, so the swimlane cannot be drawn. Open a worker to see the attempts it holds.</p>;
        const lanes: Lane[] = ws.slice(0, 40).map(w => ({
          key: w.id, label: <span class="mono">{w.logical_id ?? shortId(w.id, 12)}</span>, href: href.worker(w.id, w.deployment.id),
          segs: (m.get(w.id) ?? []).filter(x => x.started_at && (ms(x.finished_at) ?? app.cut) >= from).map(x => ({
            start: ms(x.started_at)!, end: ms(x.finished_at) ?? app.cut, hue: hue(x.status),
            title: `${x.invocation.task} #${x.number} · ${status(x.status).label}${x.duration_ms != null ? " · " + duration(x.duration_ms) : ""}`,
            href: href.run(x.invocation.run, x.invocation.deployment, { attempt: x.id }),
          })),
        }));
        return <Swimlane lanes={lanes} from={from} to={app.cut} cut={app.cut} />;
      }}</Show>
      {ws.length > 40 && <p class="muted">Showing 40 of {ws.length} workers; open a worker for its full history.</p>}
    </Card>
  );
}

export { RefLink };
