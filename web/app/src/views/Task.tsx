import type { ComponentChildren } from "preact";
import { useApp, useAsync, type App } from "../app/context.ts";
import { href, refParam } from "../app/router.ts";
import { Card, Copy, Empty, Head, KV, NR, RefLink, Show, Spark, St, Stat } from "../components/ui.tsx";
import { cmd } from "../model/commands.ts";
import * as data from "../model/data.ts";
import { ago, count, duration, humanize, pct, shortId } from "../model/format.ts";
import { refKey, type Attempt, type LineageEdge, type Ref, type RetryPolicy, type Task, type TaskCode } from "../source/types.ts";

async function loadTask(app: App, id: string, deployment: string | null) {
  const ref: Ref = deployment ? { type: "task", id, deployment } : { type: "task", id };
  const [task, td, lin] = await Promise.all([
    app.src.root().then(r => (r.collections.tasks ? app.src.get<Task>(ref) : undefined)),
    data.taskDaily(app),
    app.src.lineage(),
  ]);
  const attempts = task ? await app.src.relatedAll<Attempt>(task, "attempts", 200) : null;
  const daily = td.data.filter(r => r.task.id === id && (!deployment || !r.task.deployment || r.task.deployment === deployment));
  const mine = (r: Ref) => (r.type === "task" && r.id === id && (!deployment || !r.deployment || r.deployment === deployment));
  const inputs: LineageEdge[] = lin.data.edges.filter(e => mine(e.to));
  const outputs: LineageEdge[] = lin.data.edges.filter(e => mine(e.from));
  return { task, td, daily, attempts, inputs, outputs, ref };
}

export function TaskView({ id, deployment }: { id: string; deployment: string | null }) {
  const app = useApp();
  const a = useAsync(() => loadTask(app, id, deployment), [id, deployment]);
  return (
    <Show a={a} what="Reading the task">{d => {
      const { task } = d;
      const days = data.windowDays(app.cut);
      const attempts = d.daily.reduce((s, r) => s + r.attempts, 0);
      const failed = d.daily.reduce((s, r) => s + (r.failed ?? 0), 0);
      const retried = d.daily.reduce((s, r) => s + (r.retried ?? 0), 0);
      const p50 = med(d.daily.map(r => r.duration_p50_ms));
      const q50 = med(d.daily.map(r => r.queue_wait_p50_ms));
      if (task === null && !d.daily.length && !d.inputs.length && !d.outputs.length) {
        return <><Head crumbs={[["Runs", href.runs()]]} title={<span class="mono">{id}</span>} /><Empty>This export has no task with this name.</Empty></>;
      }
      return (
        <>
          <Head crumbs={[[app.root.namespace, href.overview()], ["Tasks"], [task?.group ?? "task"]]} title={<span class="mono">{id}</span>}
            sub={<>Task{deployment ? <> · deployment <span class="mono" title={deployment}>{shortId(deployment, 12)}</span></> : null}</>}
            actions={<a class="btn" href={href.lineage({ focus: refParam(d.ref), depth: "2" })}>Lineage ↗</a>} />
          {task === undefined && <p class="gap-note">Task definitions are not exported; this page shows what runs and lineage record about the task.</p>}
          <div class="grid g-4">
            <Stat label="Attempts · 14 d" value={d.daily.length ? count(attempts) : <NR kind={d.td.origin === "unavailable" ? "not evaluated" : "not recorded"} />} />
            <Stat label="Failure rate" value={d.daily.length ? pct(failed, attempts) ?? "—" : <NR />} small={d.daily.length ? `${retried} retried` : undefined} />
            <Stat label="Duration p50" value={p50 != null ? duration(p50) : <NR />}>{d.daily.length ? <Spark values={days.map(x => d.daily.find(r => r.day === x)?.duration_p50_ms ?? null)} label="Duration p50 per day" /> : null}</Stat>
            <Stat label="Queue wait p50" value={q50 != null ? duration(q50) : <NR />}>{d.daily.length ? <Spark values={days.map(x => d.daily.find(r => r.day === x)?.queue_wait_p50_ms ?? null)} label="Queue wait p50 per day" /> : null}</Stat>
          </div>
          {!d.daily.length && d.td.reason && <p class="gap-note">{d.td.reason}</p>}
          <div class="grid g-main section">
            <Card title="Recent attempts" flush>
              {d.attempts ? (d.attempts.rows.length ? (
                <table>
                  <thead><tr><th scope="col">Status</th><th scope="col">Run</th><th scope="col">Attempt</th><th scope="col">Worker</th><th scope="col">Started</th><th scope="col" class="r">Duration</th></tr></thead>
                  <tbody>{d.attempts.rows.slice(0, 50).map(a => (
                    <tr key={a.id}>
                      <td><St code={a.status} /></td>
                      <td><a class="link mono" href={href.run(a.invocation.run, a.invocation.deployment, { attempt: a.id })}>{shortId(a.invocation.run, 18)}</a></td>
                      <td class="num">#{a.number}</td>
                      <td>{a.worker ? <RefLink r={a.worker} /> : <NR kind="unknown" />}</td>
                      <td class="num muted">{a.started_at ? ago(a.started_at, app.cut) : <NR />}</td>
                      <td class="r num">{a.duration_ms != null ? duration(a.duration_ms) : <NR />}</td>
                    </tr>
                  ))}</tbody>
                </table>
              ) : <p class="empty-note pad">No attempts in this export.</p>) : <p class="pad">Per-task attempt history is <NR kind="not exported" />. Open a run to see its attempts.</p>}
            </Card>
            <div class="stack">
              <Card title="Definition">
                {task?.description && <p class="task-description" data-testid="task-description">{task.description}</p>}
                {task ? <KV rows={[
                  ["Group", task.group ?? <NR />],
                  ["Owners", task.owners ? task.owners.join(", ") || <NR kind="none" /> : <NR />],
                  ["Code", task.code?.ref ? <CodeLocation code={task.code} /> : <NR />],
                  ...(task.code?.bundle ? [["Source bundle", <span class="mono" title={task.code.bundle}>{shortId(task.code.bundle, 18)}</span>]] as [string, ComponentChildren][] : []),
                  ["Retries", task.retry_policy ? <span data-testid="task-retry">{retrySummary(task.retry_policy)}</span> : <NR />],
                  ["Recovery", task.recovery ? humanize(task.recovery) : <NR />],
                  ["Placement", task.placement_selector ? <span class="mono">{JSON.stringify(task.placement_selector)}</span> : <NR />],
                ]} /> : <p><NR kind="not exported" /></p>}
              </Card>
              <Card title="Inputs and outputs">
                <h4>Inputs</h4><Edges es={d.inputs} dir="from" />
                <h4>Outputs</h4><Edges es={d.outputs} dir="to" />
                {task && (task.inputs || task.outputs) && <Declared task={task} />}
              </Card>
              <Card title="Rerun (on an authorized host)"><Copy cmd={cmd.rerunDry(id)} /></Card>
            </div>
          </div>
        </>
      );
    }}</Show>
  );
}

function CodeLocation({ code }: { code: TaskCode }) {
  const where = code.file && code.line ? `${code.file}:${code.line}` : code.ref;
  return <span class="mono" data-testid="task-code" title={code.module ? `${code.module}.${code.function ?? ""}` : undefined}>
    {where}{code.function && code.file ? <span class="faint"> {code.function}()</span> : null}{code.revision ? <span class="faint"> @ {shortId(code.revision, 18)}</span> : null}
  </span>;
}

/** "2 · fixed 500 ms" or "none". */
export function retrySummary(p: RetryPolicy): string {
  const n = p.max_retries ?? 0;
  if (!n) return "none";
  const parts = [String(n)];
  if (p.delay_ms != null) parts.push(`${p.backoff ?? "fixed"} ${duration(p.delay_ms) ?? p.delay_ms + " ms"}`);
  if (p.max_delay_ms != null) parts.push(`at most ${duration(p.max_delay_ms)}`);
  if (p.jitter_permille) parts.push(`jitter ${p.jitter_permille / 10}%`);
  return parts.join(" · ");
}

/** The inputs, output slots and asset roles the plan declares. */
function Declared({ task }: { task: Task }) {
  return (
    <div data-testid="task-declared">
      <h4>Declared parameters</h4>
      {task.inputs?.length ? <ul class="edge-list">{task.inputs.map(i => <li key={i.parameter}><span class="mono">{i.parameter}</span> ← <RefLink r={i.task} />{i.slot && i.slot !== "return" ? <span class="mono faint"> .{i.slot}</span> : null}{i.optional ? <span class="faint"> optional</span> : null}</li>)}</ul> : <p class="faint">none declared</p>}
      <h4>Declared output slots</h4>
      {task.outputs?.length ? <ul class="edge-list">{task.outputs.map(o => <li key={o.slot}><span class="mono">{o.slot}</span>{o.codec ? <span class="faint"> {o.codec}</span> : null}{o.required ? null : <span class="faint"> optional</span>}</li>)}</ul> : <p class="faint">none declared</p>}
      {task.roles && task.roles.length > 0 && <>
        <h4>Asset roles</h4>
        <ul class="edge-list">{task.roles.map(r => <li key={r.parameter + refKey(r.asset)}><span class="mono">{r.parameter}</span> → <RefLink r={r.asset} /> <span class="faint">{Object.keys(r.roles).join(", ")}</span></li>)}</ul>
      </>}
    </div>
  );
}

function Edges({ es, dir }: { es: LineageEdge[]; dir: "from" | "to" }) {
  if (!es.length) return <p class="faint">none recorded</p>;
  const seen = new Map<string, LineageEdge[]>();
  for (const e of es) { const k = refKey(e[dir]) + "|" + e.layer; (seen.get(k) ?? seen.set(k, []).get(k)!).push(e); }
  return <ul class="edge-list">{[...seen.values()].map(g => <li key={g[0].id}><span class={`layer-chip ${g[0].layer}`}>{g[0].layer}</span> <RefLink r={g[0][dir]} />{g.length > 1 ? <span class="faint"> ×{g.length}</span> : null}</li>)}</ul>;
}

const med = (xs: (number | null | undefined)[]) => { const v = xs.filter((x): x is number => x != null).sort((a, b) => a - b); return v.length ? v[Math.floor(v.length / 2)] : null; };
