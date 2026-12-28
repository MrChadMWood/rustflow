import { useApp, useAsync, type App } from "../app/context.ts";
import { href } from "../app/router.ts";
import { Axis } from "../components/charts.tsx";
import { Callout, Card, Copy, Empty, Head, KV, NR, Partition, RefLink, Show, St, Stat } from "../components/ui.tsx";
import { cmd } from "../model/commands.ts";
import * as data from "../model/data.ts";
import { bytes, clock, count, dateTime, duration, humanize, ms, shortId } from "../model/format.ts";
import { PLACEMENT_REASON, status } from "../model/status.ts";
import { ReceiptLineage } from "./ReceiptLineage.tsx";
import type { Attempt, Invocation, InvocationRef, Materialization, ObservedSchema, Run, RunSelection, SlicePin, Worker } from "../source/types.ts";

const MAX = 5000;

async function loadRun(app: App, id: string, deployment: string | null) {
  const run = await app.src.get<Run>(deployment ? { type: "run", id, deployment } : { type: "run", id });
  if (!run) return null;
  let attempts: Attempt[] | null = null;
  let invocations: Invocation[] | null = null;
  const direct = await app.src.relatedAll<Attempt>(run, "attempts", MAX);
  if (direct) attempts = direct.rows;
  // The run's attempts relation is enough for this page (design §10: at most
  // five files); invocations are read only to reach attempts without it.
  const members = attempts ? null : await app.src.relatedAll<InvocationRef | Invocation>(run, "invocations", 500);
  if (members) {
    // 1.1 exports list full invocation resources; older ones list refs.
    const isResource = (r: InvocationRef | Invocation): r is Invocation => typeof r.deployment === "object";
    invocations = (await Promise.all(members.rows.map(r => isResource(r) ? r : app.src.get<Invocation>(r)))).filter((x): x is Invocation => !!x);
    if (!attempts) {
      attempts = [];
      for (const inv of invocations) attempts.push(...((await app.src.relatedAll<Attempt>(inv, "attempts", 500))?.rows ?? []));
    }
  }
  const ws = await data.workers(app);
  return { run, attempts, invocations, workers: new Map((ws?.rows ?? []).map(w => [w.id, w])) };
}
type Loaded = NonNullable<Awaited<ReturnType<typeof loadRun>>>;

export function RunView({ id, params }: { id: string; params: URLSearchParams }) {
  const app = useApp();
  const dep = params.get("d");
  const a = useAsync(() => loadRun(app, id, dep), [id, dep]);
  return (
    <Show a={a} what="Reading the run">{d => {
      if (!d) return <><Head crumbs={[["Runs", href.runs()]]} title={id} /><Empty>This export has no run with this ID{dep ? " in this deployment" : ""}.</Empty></>;
      return <RunBody d={d} params={params} />;
    }}</Show>
  );
}

function RunBody({ d, params }: { d: Loaded; params: URLSearchParams }) {
  const app = useApp();
  const { run } = d;
  const by = params.get("by") === "worker" ? "worker" : "task";
  const selId = params.get("attempt");
  const selTask = params.get("task");
  const atts = d.attempts ?? [];
  const sel = (selId ? atts.find(a => a.id === selId) : selTask ? atts.filter(a => a.invocation.task === selTask).at(-1) : null) ?? null;
  const setP = (patch: Record<string, string | null>) => {
    const p = new URLSearchParams(params);
    for (const [k, v] of Object.entries(patch)) if (v == null) p.delete(k); else p.set(k, v);
    location.hash = href.run(run.id, run.deployment.id, Object.fromEntries([...p.entries()].filter(([k]) => k !== "d")));
  };
  const timed = atts.some(a => a.started_at || a.ready_at);
  const invs = new Map<string, Attempt[]>();
  for (const a of atts) (invs.get(a.invocation.task) ?? invs.set(a.invocation.task, []).get(a.invocation.task)!).push(a);
  const failed = [...invs.values()].filter(t => ["failed", "upstream_failed"].includes(t.at(-1)!.status)).length;
  const retried = [...invs.values()].filter(t => t.length > 1).length;
  const queue = atts.reduce((s, a) => s + (a.queue_wait_ms ?? 0), 0);
  const workersUsed = new Set(atts.map(a => a.worker?.id).filter(Boolean)).size;
  const firstTask = [...invs.keys()][0];
  return (
    <>
      <Head crumbs={[[app.root.namespace, href.overview()], ["Runs", href.runs()], [run.job ?? "run"]]}
        title={<span class="mono">{run.id}</span>}
        sub={<>{run.status ? <St code={run.status} /> : <NR kind="not evaluated" title="Run status is not evaluated by this export" />}
          {" "}{run.job ? <>job <a class="link" href={href.runs({ job: run.job })}>{run.job}</a></> : null}
          {run.trigger ? <> · <StartedBy t={run.trigger} /></> : null}
          {run.partition_key ? <> · partition <Partition k={run.partition_key} /></> : null}
          {" · deployment "}<span class="mono" title={run.deployment.id}>{shortId(run.deployment.id ?? "", 12)}</span></>}
        actions={<details class="cmds"><summary class="btn">Commands</summary><div class="cmd-pop"><p class="muted">A static export cannot act. Run these on an authorized host.</p><Copy cmd={cmd.resume()} />{firstTask && <Copy cmd={cmd.rerunDry(firstTask)} />}</div></details>} />
      {run.coverage === "outside_window" ? <p class="gap-note">This run is outside the export window: its status and counts are exported, its attempts and invocations are not. Re-export with a wider window to see them.</p>
        : run.coverage && run.coverage !== "complete" && <p class="gap-note">Coverage of this run: {humanize(run.coverage)}. Unaccepted work and run status are not evaluated.</p>}
      <div class="grid g-4">
        <Stat label="Duration" value={run.duration_ms != null ? duration(run.duration_ms) : run.status === "running" ? "running" : <NR />} foot={run.started_at ? `started ${dateTime(run.started_at)}` : "start not recorded"} />
        <Stat label="Tasks · attempts" value={<>{count(run.counts?.invocations ?? invs.size)}<small>{count(run.counts?.attempts ?? atts.length)} attempts</small></>}
          foot={atts.length < (run.counts?.attempts ?? 0) ? `timeline shows the first ${count(atts.length)}` : undefined} />
        <Stat label="Failed · retried" value={<>{failed ? <span class="fail-ink">{failed}</span> : 0}<small>{retried} retried</small></>} />
        <Stat label="Queue wait · workers" value={timed ? duration(queue) : <NR />} small={atts.some(a => a.worker) ? `${workersUsed} worker${workersUsed === 1 ? "" : "s"}` : undefined} foot="Total ready → claimed" />
      </div>
      {run.partitions?.length ? <Selections rows={run.partitions} /> : null}
      {run.plan_budgets && <p class="muted">Plan budgets (revision <span class="mono" title={run.plan_budgets.revision}>{shortId(run.plan_budgets.revision, 12)}</span>): task {duration(run.plan_budgets.task_ms)} · exchange {duration(run.plan_budgets.exchange_ms)} · staging {duration(run.plan_budgets.staging_ms)}</p>}
      <div class="grid g-main section">
        <Card title="Timeline" aside={<div class="seg" role="group" aria-label="Group rows by">
          <button type="button" aria-pressed={by === "task"} onClick={() => setP({ by: null })}>By task</button>
          <button type="button" aria-pressed={by === "worker"} onClick={() => setP({ by: "worker" })}>By worker</button></div>} flush>
          {!atts.length ? <p class="empty-note pad">{d.attempts ? "No attempts in this run." : <>Attempts are <NR kind="not exported" /> for this run.</>}</p>
            : timed ? <Gantt atts={atts} by={by} cut={app.cut} sel={sel} onPick={a => setP({ attempt: a.id, task: null, path: null, via: null })} workers={d.workers} />
            : <AttemptTable atts={atts} by={by} sel={sel} onPick={a => setP({ attempt: a.id, task: null, path: null, via: null })} workers={d.workers} />}
        </Card>
        <div class="stack">
          <Card title="Attempt">{sel ? <AttemptPanel a={sel} workers={d.workers} /> : <p class="muted">Select an attempt in the timeline.</p>}</Card>
          {sel?.accepted && <Card title="Task receipt lineage and impact" id="receipt-lineage"><Receipt a={sel} params={params} /></Card>}
        </div>
      </div>
    </>
  );
}

function Receipt({ a, params }: { a: Attempt; params: URLSearchParams }) {
  const app = useApp();
  const inv = useAsync(() => app.src.get<Invocation>(a.invocation), [a.id]);
  return <Show a={inv} what="Reading the receipt">{i => i ? <>{i.asset_inputs?.length ? <InputSlices pins={i.asset_inputs} /> : null}<ReceiptLineage inv={i} params={params} /></> : <p><NR kind="not exported" /></p>}</Show>;
}

const selectionText = (s: RunSelection["selection"]) =>
  s == null ? "not selected" : s === "all" ? "all keys" : s.range ? `${s.range[0]} → ${s.range[1]}` : (s.keys ?? []).join(", ");

/** The partitions the run pinned at submission, per domain, at the domain revision it read. */
function Selections({ rows }: { rows: RunSelection[] }) {
  return (
    <div class="section">
      <Card title="Partitions selected at submission" id="run-partitions" flush>
        <table data-testid="run-partitions"><caption class="sr-only">Partitions selected at submission</caption>
          <thead><tr><th scope="col">Domain</th><th scope="col">Kind</th><th scope="col">Revision</th><th scope="col">Selection</th><th scope="col" class="num">Keys</th></tr></thead>
          <tbody>{rows.map(r => <tr key={r.domain}><td class="mono">{r.domain}</td><td>{r.kind ? humanize(r.kind) : <NR />}</td><td class="num">{r.revision}</td><td class="mono">{selectionText(r.selection)}</td><td class="num">{count(r.count)}</td></tr>)}</tbody>
        </table>
      </Card>
    </div>
  );
}

/** The input slices the invocation was delivered: pinned at its first admission, they never move. */
function InputSlices({ pins }: { pins: SlicePin[] }) {
  return (
    <div class="pmatrix-wrap">
      <h4>Input partitions</h4>
      <table data-testid="input-slices"><caption class="sr-only">Input partitions pinned at admission</caption>
        <thead><tr><th scope="col">Input</th><th scope="col">Partition</th><th scope="col">Pinned</th><th scope="col">From run</th></tr></thead>
        <tbody>{pins.map(p => <tr key={`${p.parameter}\u0000${p.partition_key ?? ""}`}><td><span class="mono">{p.parameter}</span><br /><RefLink r={p.asset} /></td><td><Partition k={p.partition_key} /></td>
          <td><St code={p.state === "bound" ? "materialized" : p.state === "empty" ? "completed_empty" : "missing"} />{p.state === "out_of_range" ? <span class="faint"> out of range</span> : null}</td>
          <td>{p.source_run ? <RefLink r={p.source_run} /> : <span class="faint">no record</span>}</td></tr>)}</tbody>
      </table>
    </div>
  );
}

const workerName = (ws: Map<string, Worker>, a: Attempt) => a.worker ? ws.get(a.worker.id!)?.logical_id ?? shortId(a.worker.id!, 10) : null;

function Gantt({ atts, by, cut, sel, onPick, workers }: { atts: Attempt[]; by: string; cut: number; sel: Attempt | null; onPick: (a: Attempt) => void; workers: Map<string, Worker> }) {
  const t = (a: Attempt) => [ms(a.ready_at) ?? ms(a.claimed_at) ?? ms(a.started_at), ms(a.finished_at)] as const;
  const from = Math.min(...atts.map(a => t(a)[0] ?? Infinity));
  const end = Math.max(...atts.map(a => t(a)[1] ?? (TERM(a) ? t(a)[0] ?? from : cut)));
  const span = Math.max(1000, end - from);
  const x = (v: number) => `${((v - from) / span) * 100}%`;
  const w = (a: number, b: number) => `${Math.max(0.4, ((b - a) / span) * 100)}%`;
  const groups = new Map<string, Attempt[]>();
  for (const a of atts) {
    const k = by === "worker" ? (workerName(workers, a) ?? "no worker (not claimed)") : a.invocation.task;
    (groups.get(k) ?? groups.set(k, []).get(k)!).push(a);
  }
  const keys = [...groups.keys()].sort((p, q) => (Math.min(...groups.get(p)!.map(a => t(a)[0] ?? 0)) - Math.min(...groups.get(q)!.map(a => t(a)[0] ?? 0))));
  return (
    <div class="gantt" role="group" aria-label={`Attempt timeline grouped by ${by}`}>
      <div class="axis"><span /><div class="ticks-wrap"><Axis from={from} to={from + span} /></div></div>
      {keys.map(k => (
        <div class="row" key={k}>
          <div class="lab"><span class="t" title={k}>{k}</span>{by === "task" && groups.get(k)![0].worker && <span class="lane-tag">{workerName(workers, groups.get(k)!.at(-1)!)}</span>}</div>
          <div class="track">
            {groups.get(k)!.map(a => {
              const ready = ms(a.ready_at), claimed = ms(a.claimed_at), started = ms(a.started_at), fin = ms(a.finished_at);
              const s0 = started ?? claimed ?? ready ?? from;
              const e0 = fin ?? (TERM(a) ? s0 : cut);
              const cls = a.outcome === "completed_empty" || a.outcome === "no_op" ? "empty" : a.status === "unknown_effects" ? "unknown" : a.status;
              const label = `${a.invocation.task} attempt ${a.number}: ${status(a.status).label}${a.duration_ms != null ? ", ran " + duration(a.duration_ms) : ""}${a.queue_wait_ms != null ? ", waited " + duration(a.queue_wait_ms) : ""}${a.worker ? ", on " + workerName(workers, a) : ""}`;
              return (
                <span key={a.id}>
                  {ready != null && claimed != null && claimed > ready && <span class="bar wait" style={{ left: x(ready), width: w(ready, claimed) }} title={`queue wait ${duration(claimed - ready)}`} />}
                  <button type="button" class={`bar ${cls}${sel?.id === a.id ? " sel" : ""}`} style={{ left: x(s0), width: w(s0, e0) }} aria-label={label} title={label} aria-pressed={sel?.id === a.id} onClick={() => onPick(a)}>
                    {a.number > 1 && <span class="att">{a.number}</span>}
                  </button>
                </span>
              );
            })}
          </div>
        </div>
      ))}
      {end >= cut - 1000 && <p class="faint pad">The timeline ends at the export cut ({clock(new Date(cut).toISOString())} UTC); unfinished attempts extend to it.</p>}
    </div>
  );
}
const TERM = (a: Attempt) => ["succeeded", "failed", "skipped", "upstream_failed", "cancelled", "unknown_effects"].includes(a.status);

function AttemptTable({ atts, by, sel, onPick, workers }: { atts: Attempt[]; by: string; sel: Attempt | null; onPick: (a: Attempt) => void; workers: Map<string, Worker> }) {
  const sorted = atts.slice().sort((a, b) => by === "worker" ? (workerName(workers, a) ?? "~").localeCompare(workerName(workers, b) ?? "~") : a.invocation.task.localeCompare(b.invocation.task) || a.number - b.number);
  return (
    <>
      <p class="gap-note pad">Attempt lifecycle instants (ready, claimed, started, finished) are not recorded in this export, so attempts are listed without a time axis.</p>
      <table>
        <thead><tr><th scope="col">{by === "worker" ? "Worker" : "Task"}</th><th scope="col">Attempt</th><th scope="col">Status</th><th scope="col">{by === "worker" ? "Task" : "Worker"}</th></tr></thead>
        <tbody>{sorted.map(a => (
          <tr key={a.id} class={sel?.id === a.id ? "sel" : ""}>
            <td>{by === "worker" ? (workerName(workers, a) ? <RefLink r={a.worker!} label={workerName(workers, a)!} /> : <NR kind="unknown" title="The export names the worker only for the accepted attempt" />) : <span class="mono">{a.invocation.task}</span>}</td>
            <td><button type="button" class="link-btn mono" aria-pressed={sel?.id === a.id} onClick={() => onPick(a)}>#{a.number} {shortId(a.id, 10)}</button></td>
            <td><St code={a.status} /></td>
            <td>{by === "worker" ? <span class="mono">{a.invocation.task}</span> : a.worker ? <RefLink r={a.worker} label={workerName(workers, a)!} /> : <NR kind="unknown" title="The export names the worker only for the accepted attempt" />}</td>
          </tr>
        ))}</tbody>
      </table>
    </>
  );
}

export function AttemptPanel({ a, workers }: { a: Attempt; workers: Map<string, Worker> }) {
  const app = useApp();
  const outputs = useAsync(async () => {
    const inv = await app.src.get<Invocation>(a.invocation);
    if (!inv) return null;
    return (await app.src.relatedAll<Materialization>(inv, "materializations", 200))?.rows.filter(m => !m.attempt || m.attempt.id === a.id) ?? null;
  }, [a.id]);
  const values = useAsync(async () => a.accepted ? (await app.src.get<Invocation>(a.invocation))?.outputs ?? null : null, [a.id]);
  const queued = ["queued", "blocked", "waiting", "ready", "deferred"].includes(a.status);
  return (
    <div class="attempt">
      <h3><span class="mono">{a.invocation.task}</span> · attempt {a.number}</h3>
      <p><St code={a.status} />{a.outcome ? <> <St code={a.outcome} /></> : null}{a.accepted ? <span class="faint"> accepted</span> : null}</p>
      {a.error && <Callout kind="fail" title={a.error.class}>{a.error.message ?? <NR />}</Callout>}
      {!a.error && a.status === "failed" && <p class="gap-note">The failure class and message are not recorded in this export.</p>}
      {a.status === "unknown_effects" && <Callout kind="held" title="Effects are uncertain">The attempt stopped without an accepted outcome. Protected scopes stay held until an operator resolves them. <a class="link" href={href.recovery()}>Recovery holds →</a></Callout>}
      {queued && (a.placement ? (
        <div class="why">
          <h4>Why it is waiting</h4>
          <p><b>{PLACEMENT_REASON[a.placement.reason] ?? `Other: ${a.placement.reason}`}</b>{a.placement.summary ? ". " + a.placement.summary : ""}</p>
          {a.placement.candidates && a.placement.candidates.length > 0 && (
            <table><caption class="sr-only">Placement candidates</caption><thead><tr><th scope="col">Worker</th><th scope="col">Eligible</th><th scope="col">Reason</th></tr></thead>
              <tbody>{a.placement.candidates.map(c => <tr key={c.worker.id}><td><RefLink r={c.worker} label={workers.get(c.worker.id!)?.logical_id ?? undefined} /></td><td>{c.eligible ? <span class="ok-ink">yes</span> : "no"}</td><td>{PLACEMENT_REASON[c.reason] ?? c.reason}{c.summary ? <div class="faint">{c.summary}</div> : null}</td></tr>)}</tbody></table>
          )}
          {a.placement.as_of && <p class="faint">Explanation as of {dateTime(a.placement.as_of)}.</p>}
        </div>
      ) : <p class="gap-note">No placement explanation is exported for this waiting attempt.</p>)}
      <KV rows={[
        ["Attempt ID", <span class="mono">{a.id}</span>],
        ["Invocation", <span class="mono">{a.invocation.run} / {a.invocation.task}</span>],
        ["Revision", <span class="mono" title={a.invocation.revision}>{shortId(a.invocation.revision, 18)}</span>],
        ["Worker", a.worker ? <RefLink r={a.worker} label={workers.get(a.worker.id!)?.logical_id ?? undefined} /> : queued ? "not claimed" : <NR kind="unknown" title="The export names the worker only for the accepted attempt" />],
        ["Placement revision", a.placement_revision ?? <NR />],
        ["Ready", a.ready_at ? dateTime(a.ready_at) : <NR />],
        ["Claimed", a.claimed_at ? dateTime(a.claimed_at) : <NR />],
        ["Started", a.started_at ? dateTime(a.started_at) : <NR />],
        ["Finished", a.finished_at ? dateTime(a.finished_at) : <NR />],
        ["Queue wait", a.queue_wait_ms != null ? duration(a.queue_wait_ms) : <NR />],
        ["Duration", a.duration_ms != null ? duration(a.duration_ms) : <NR />],
        ["CPU · peak memory", a.resources ? `${duration(a.resources.cpu_ms) ?? "—"} · ${bytes(a.resources.peak_rss_bytes) ?? "—"}` : <NR />],
      ]} />
      <h4>Outputs</h4>
      <Show a={outputs} what="Reading outputs">{o => o === null ? <p><NR kind="not exported" /></p> : o.length ? (
        <ul class="outputs">{o.map(m => <li key={m.id}><St code={(m.type as string) === "coverage" ? "completed_empty" : "materialized"} /> <RefLink r={m.asset} /> <Partition k={m.partition_key} /></li>)}</ul>
      ) : a.outcome === "completed_empty" ? <p>Completed with no data (recorded as completion evidence).</p> : <p class="muted">No outputs recorded for this attempt.</p>}</Show>
      <Show a={values} what="Reading values">{v => v && v.length ? <>
        <h4>Values</h4>
        <table data-testid="attempt-values"><caption class="sr-only">Accepted values</caption>
          <thead><tr><th scope="col">Slot</th><th scope="col" class="r">Size</th><th scope="col">Version</th><th scope="col">Codec</th><th scope="col">Format</th><th scope="col">Schema</th></tr></thead>
          <tbody>{v.map(x => <tr key={x.slot}>
            <td class="mono">{x.slot}</td>
            <td class="r num" title={`${x.bytes} bytes`}>{bytes(x.bytes)}</td>
            <td class="mono" title={x.version}>{x.version}</td>
            <td>{x.codec ?? <NR />}</td>
            <td>{x.format ?? (x.representation === "external" ? <span class="faint">external</span> : <NR />)}</td>
            <td>{x.schema ? <span class="mono" title={x.schema.digest}>{schemaText(x.schema)}</span> : <span class="faint">none observed</span>}</td>
          </tr>)}</tbody></table>
      </> : null}</Show>
      <h4>Logs</h4>
      <p class="muted">Logs are not part of this export. Inspect the retained report on an authorized host:</p>
      <Copy cmd={cmd.inspect()} />
    </div>
  );
}

/** An observed schema in one line: Arrow fields with types and rows, or an npy dtype and shape. */
function schemaText(s: ObservedSchema): string {
  if (s.format === "npy/1") return `${s.dtype ?? "?"} (${(s.shape ?? []).join(" × ")})`;
  const fields = s.fields.map(f => `${f.name}: ${f.type ?? "?"}`).join(", ");
  return s.rows != null ? `${fields} · ${count(s.rows)} rows` : fields;
}

/** What started the run: its automation, key and tick, or its actor. */
function StartedBy({ t }: { t: NonNullable<Run["trigger"]> }) {
  return (
    <span class="started-by">
      {"started by "}{humanize(t.kind ?? "")}
      {t.source ? <> <RefLink r={t.source} label={t.source.id ?? undefined} /></> : null}
      {t.key ? <> · key <span class="mono">{t.key}</span></> : null}
      {t.scheduled_at ? <> · tick {dateTime(t.scheduled_at)}</> : null}
      {t.upstream ? <> · after <RefLink r={t.upstream} /></> : null}
      {t.evaluation ? <> · evaluation</> : null}
      {t.actor ? " by " + t.actor : ""}
    </span>
  );
}
