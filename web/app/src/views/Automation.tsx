import { useApp, useAsync, type App } from "../app/context.ts";
import { href } from "../app/router.ts";
import { Card, Empty, Head, KV, NR, Partition, RefLink, Show, St, Tabs } from "../components/ui.tsx";
import * as data from "../model/data.ts";
import { ago, count, dateTime, humanize } from "../model/format.ts";
import type { Automation, AutomationEvaluation } from "../source/types.ts";

async function load(app: App) {
  const [autos, bfs] = await Promise.all([data.automations(app), data.backfills(app)]);
  return { autos, bfs };
}

export function AutomationView({ params }: { params: URLSearchParams }) {
  const app = useApp();
  const tab = params.get("tab") ?? "automations";
  const sel = params.get("a");
  const a = useAsync(() => load(app), []);
  return (
    <>
      <Head crumbs={[[app.root.namespace, href.overview()], ["Automation"]]} title="Automation" sub="Schedules, sensors and backfills. Read-only: evaluations are recorded by RustFlow, never triggered from here." />
      <Show a={a} what="Reading automation">{d => (
        <>
          <Tabs current={tab} tabs={[
            { id: "automations", label: "Schedules & sensors", href: href.automation(), n: d.autos?.total ?? null },
            { id: "backfills", label: "Backfills", href: href.automation({ tab: "backfills" }), n: d.bfs?.total ?? null },
          ]} />
          {tab === "backfills" ? <Backfills bfs={d.bfs} /> : <Automations autos={d.autos} sel={sel} />}
        </>
      )}</Show>
    </>
  );
}

function Automations({ autos, sel }: { autos: Awaited<ReturnType<typeof load>>["autos"]; sel: string | null }) {
  const { cut } = useApp();
  if (!autos) return <p>Schedules and sensors are <NR kind="not exported" /> in this export.</p>;
  if (!autos.rows.length) return <Empty>No schedules or sensors are recorded.</Empty>;
  const current = sel ? autos.rows.find(a => a.id === sel) ?? null : null;
  return (
    <div class="grid g-main">
      <Card title="Schedules and sensors" flush>
        <table>
          <thead><tr><th scope="col">Name</th><th scope="col">Kind</th><th scope="col">Target</th><th scope="col">Spec</th><th scope="col">Enabled</th><th scope="col">Last evaluated</th><th scope="col">Next due</th></tr></thead>
          <tbody>{autos.rows.map(a => (
            <tr key={a.id} class={current?.id === a.id ? "sel" : ""}>
              <td><a class="link mono" href={href.automation({ a: a.id })} aria-current={current?.id === a.id ? "true" : undefined}>{a.id}</a></td>
              <td>{humanize(a.kind)}</td>
              <td>{a.target ? <RefLink r={a.target} /> : <NR />}</td>
              <td class="mono">{a.spec ?? <NR />}</td>
              <td>{a.enabled == null ? <NR /> : a.enabled ? "yes" : <span class="warn-ink">paused</span>}</td>
              <td class="num muted">{a.last_evaluated_at ? ago(a.last_evaluated_at, cut) : <NR />}</td>
              <td class="num muted">{a.next_due_at ? dateTime(a.next_due_at) : <NR />}</td>
            </tr>
          ))}</tbody>
        </table>
      </Card>
      <Card title={current ? <span class="mono">{current.id}</span> : "Evaluations"}>
        {current ? <Evaluations a={current} /> : <p class="muted">Select a schedule or sensor to see its recent evaluations.</p>}
      </Card>
    </div>
  );
}

function Evaluations({ a }: { a: Automation }) {
  const app = useApp();
  const ev = useAsync(() => app.src.relatedAll<AutomationEvaluation>(a, "evaluations", 200), [a.id]);
  return (
    <>
      {a.description && <p class="muted">{a.description}</p>}
      <Show a={ev} what="Reading evaluations">{e => !e ? <p>Evaluations are <NR kind="not exported" />.</p> : !e.rows.length ? <p class="muted">No evaluations recorded.</p> : (
        <ul class="timeline">{e.rows.slice(0, 60).map(x => (
          <li key={x.id}>
            <St code={x.result} /> <span class="num muted">{x.evaluated_at ? ago(x.evaluated_at, app.cut) : <NR />}</span>
            {x.skip_reason ? <span class="faint"> · {humanize(x.skip_reason)}</span> : null}
            {x.requests?.length ? <span> · {x.requests.map((r, i) => <span key={i}>{i ? ", " : ""}<RefLink r={r} /></span>)}</span> : null}
          </li>
        ))}</ul>
      )}</Show>
    </>
  );
}

function Backfills({ bfs }: { bfs: Awaited<ReturnType<typeof load>>["bfs"] }) {
  const { cut } = useApp();
  if (!bfs) return <p>Backfills are <NR kind="not exported" /> in this export.</p>;
  if (!bfs.rows.length) return <Empty>No backfills are recorded.</Empty>;
  return (
    <div class="stack">
      {bfs.rows.map(b => {
        const p = b.progress ?? null;
        const total = p ? Object.values(p).reduce((s, x) => s + x, 0) : 0;
        return (
          <Card key={b.id} title={<><span class="mono">{b.id}</span> {b.status ? <St code={b.status} /> : <NR />}</>} aside={b.created_at ? `created ${ago(b.created_at, cut)}` : undefined}>
            <KV rows={[
              ["Target", b.target ? <RefLink r={b.target} /> : <NR />],
              ["Selection", b.selection ? (b.selection.from || b.selection.to ? <><Partition k={b.selection.from} /> → <Partition k={b.selection.to} /></> : `${count(b.selection.partition_keys?.length ?? 0)} partitions`) : <NR />],
              ["Requested by", b.actor ?? <NR />],
              ["Runs", b.runs ? count(b.runs.length) : <NR />],
            ]} />
            {p && total > 0 && (
              <div class="stackbar" role="img" aria-label={Object.entries(p).map(([k, v]) => `${humanize(k)} ${v}`).join(", ")}>
                {Object.entries(p).filter(([, v]) => v > 0).map(([k, v]) => <span key={k} class={`seg m-${k === "materialized" || k === "succeeded" ? "ok" : k === "failed" ? "fail" : k === "running" ? "run" : "idle"}`} style={{ width: `${(v / total) * 100}%` }} title={`${humanize(k)}: ${v}`} />)}
              </div>
            )}
            {p && <p class="muted">{Object.entries(p).map(([k, v]) => `${humanize(k)} ${count(v)}`).join(" · ")}</p>}
          </Card>
        );
      })}
    </div>
  );
}
