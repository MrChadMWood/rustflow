import { useApp, useAsync, type App } from "../app/context.ts";
import { href } from "../app/router.ts";
import { Swimlane } from "../components/charts.tsx";
import { Card, Empty, Head, KV, NR, Show, St } from "../components/ui.tsx";
import { ago, bytes, count, dateTime, duration, ms, shortId } from "../model/format.ts";
import { hue, status } from "../model/status.ts";
import type { Attempt, Worker } from "../source/types.ts";
import { workerState } from "./Cluster.tsx";

async function loadWorker(app: App, id: string, deployment: string | null) {
  const w = await app.src.get<Worker>(deployment ? { type: "worker", id, deployment } : { type: "worker", id });
  if (!w) return null;
  // One relation page (newest attempts first): an entity page stays within its file budget.
  const page = await app.src.related<Attempt>(w, "attempts");
  return { w, atts: page ? { rows: page.data, total: page.page.total } : null };
}

export function WorkerView({ id, deployment }: { id: string; deployment: string | null }) {
  const app = useApp();
  const a = useAsync(() => loadWorker(app, id, deployment), [id, deployment]);
  return (
    <Show a={a} what="Reading the worker">{d => {
      if (!d) return <><Head crumbs={[["Cluster", href.cluster()]]} title={<span class="mono">{id}</span>} /><Empty>This export has no worker with this ID.</Empty></>;
      const { w, atts } = d;
      const st = workerState(w, app.cut);
      const rows = atts?.rows ?? [];
      const timed = rows.filter(x => x.started_at);
      const from = app.cut - 24 * 3600e3;
      return (
        <>
          <Head crumbs={[[app.root.namespace, href.overview()], ["Cluster", href.cluster()], ["worker"]]} title={<span class="mono">{w.logical_id ?? w.id}</span>}
            sub={<><St code={st} />{w.host?.name ? " · " + w.host.name : ""}</>} />
          <div class="grid g-main">
            <div class="stack">
              <Card title="Last 24 h">
                {timed.length ? <Swimlane from={from} to={app.cut} cut={app.cut} lanes={[{ key: w.id, label: "attempts", segs: timed.filter(x => (ms(x.finished_at) ?? app.cut) >= from).map(x => ({ start: ms(x.started_at)!, end: ms(x.finished_at) ?? app.cut, hue: hue(x.status), title: `${x.invocation.task} #${x.number} · ${status(x.status).label}`, href: href.run(x.invocation.run, x.invocation.deployment, { attempt: x.id }) })) }]} />
                  : <p class="gap-note">Attempt instants are not recorded in this export; attempts are listed below without a time axis.</p>}
              </Card>
              <Card title={`Attempts${atts ? " · " + count(atts.total) : ""}`} aside={atts && atts.total > rows.length ? `newest ${count(rows.length)}` : undefined} flush>
                {!atts ? <p class="pad">Attempts are <NR kind="not exported" /> for this worker.</p> : !rows.length ? <p class="empty-note pad">No attempts recorded on this worker.</p> : (
                  <table>
                    <thead><tr><th scope="col">Status</th><th scope="col">Task</th><th scope="col">Run</th><th scope="col">Started</th><th scope="col" class="r">Duration</th></tr></thead>
                    <tbody>{rows.slice(0, 200).map(x => (
                      <tr key={x.id}>
                        <td><St code={x.status} /></td>
                        <td class="mono">{x.invocation.task} <span class="faint">#{x.number}</span></td>
                        <td><a class="link mono" href={href.run(x.invocation.run, x.invocation.deployment, { attempt: x.id })}>{shortId(x.invocation.run, 18)}</a></td>
                        <td class="num muted">{x.started_at ? ago(x.started_at, app.cut) : <NR />}</td>
                        <td class="r num">{x.duration_ms != null ? duration(x.duration_ms) : <NR />}</td>
                      </tr>
                    ))}</tbody>
                  </table>
                )}
              </Card>
            </div>
            <Card title="Worker">
              <KV rows={[
                ["Incarnation", <span class="mono">{w.id}</span>],
                ["Logical ID", w.logical_id ?? <NR />],
                ["Admission", w.admission ?? <NR />],
                ["Registered", w.registered_at ? dateTime(w.registered_at) : <NR />],
                ["Last heartbeat", w.last_heartbeat_at ? `${dateTime(w.last_heartbeat_at)} · ${ago(w.last_heartbeat_at, app.cut)}` : <NR />],
                ["Slots", w.capacity?.slots ?? <NR />],
                ["CPUs · memory", w.host ? `${w.host.cpus ?? "—"} · ${bytes(w.host.memory_bytes) ?? "—"}` : <NR />],
                ["Pools", w.pools ? w.pools.join(", ") || <NR kind="none" /> : <NR />],
                ["Task groups", w.task_groups ? w.task_groups.join(", ") || <NR kind="none" /> : <NR />],
                ["Labels", w.labels ? w.labels.join(", ") || <NR kind="none" /> : <NR />],
                ["Runtime", w.runtime ? <span class="mono">{Object.entries(w.runtime).map(([k, v]) => `${k}=${String(v)}`).join(" ")}</span> : <NR />],
                ["Deployment", <span class="mono" title={w.deployment.id}>{shortId(w.deployment.id ?? "", 12)}</span>],
              ]} />
            </Card>
          </div>
        </>
      );
    }}</Show>
  );
}
