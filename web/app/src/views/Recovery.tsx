// Read-only recovery holds. The app never resolves a hold; it names the
// native commands and their consequences for an authorized operator.
import { useApp, useAsync } from "../app/context.ts";
import { href } from "../app/router.ts";
import { Callout, Card, Copy, Empty, Head, KV, NR, Partition, RefLink, Show, St } from "../components/ui.tsx";
import { cmd } from "../model/commands.ts";
import * as data from "../model/data.ts";
import { ago, dateTime, humanize, shortId } from "../model/format.ts";
import { COVERAGE_TEXT, RESOLUTION } from "../model/status.ts";
import type { RecoveryHold } from "../source/types.ts";

export function RecoveryView() {
  const app = useApp();
  const a = useAsync(() => data.holds(app), []);
  const cov = data.coverage(app, "recovery_holds");
  return (
    <>
      <Head crumbs={[[app.root.namespace, href.overview()], ["Recovery"]]} title="Recovery holds"
        sub="Protected work whose effects are uncertain. Held scopes stay blocked until an operator resolves them on an authorized host." />
      <Show a={a} what="Reading recovery holds">{h => {
        if (!h) return <Callout kind="info" title="Recovery holds are not evaluated by this export">{cov ? COVERAGE_TEXT[cov] ?? `Other: ${cov}` : "No coverage statement"}. The absence of holds here does not mean there are none. List them on an authorized host:<Copy cmd={cmd.recoveryList()} /></Callout>;
        const open = h.rows.filter(x => x.state === "open"), done = h.rows.filter(x => x.state !== "open");
        return (
          <>
            {!open.length ? <Empty>No open recovery holds at the export cut.</Empty> : open.map(x => <Hold key={x.id} h={x} />)}
            {done.length > 0 && (
              <Card title={`Resolved · ${done.length}`} class="section" flush>
                <table>
                  <thead><tr><th scope="col">Scope</th><th scope="col">Task</th><th scope="col">Resolution</th><th scope="col">By</th><th scope="col">When</th></tr></thead>
                  <tbody>{done.map(x => { const r = x.history?.at(-1); return (
                    <tr key={x.id}><td>{x.scope.asset ? <><RefLink r={x.scope.asset} /> <Partition k={x.scope.partition_key} /></> : x.scope.resource ?? <NR />}</td><td>{x.task ? <RefLink r={x.task} /> : <NR />}</td><td>{r ? RESOLUTION[r.resolution]?.label ?? `Other: ${r.resolution}` : <NR />}</td><td>{r?.actor ?? <NR />}</td><td class="num muted">{r ? ago(r.at, app.cut) : <NR />}</td></tr>
                  ); })}</tbody>
                </table>
              </Card>
            )}
          </>
        );
      }}</Show>
    </>
  );
}

function Hold({ h }: { h: RecoveryHold }) {
  const { cut } = useApp();
  const res = h.resolutions ?? [];
  return (
    <Card class="hold section" title={<><St code="held" /> {h.scope.asset ? <><RefLink r={h.scope.asset} /> <Partition k={h.scope.partition_key} /></> : <span class="mono">{h.scope.resource ?? h.id}</span>}</>}
      aside={h.opened_at ? <span title={dateTime(h.opened_at) ?? undefined}>opened {ago(h.opened_at, cut)}</span> : <NR />}>
      <p><b>{h.reason ? humanize(h.reason) : <NR />}</b>{h.summary ? ". " + h.summary : ""}</p>
      <div class="grid g-2">
        <KV rows={[
          ["Hold", <span class="mono" title={h.id}>{shortId(h.id, 20)}</span>],
          ["Task", h.task ? <RefLink r={h.task} /> : <NR />],
          ["Run", h.run ? <RefLink r={h.run} /> : <NR />],
          ["Attempt", h.attempt ? <span class="mono">{shortId(h.attempt.id!, 16)}</span> : <NR />],
          ["Blocked inputs", h.pending_inputs ? (h.pending_inputs.length ? h.pending_inputs.map((p, i) => <div key={i}><RefLink r={p.asset} /> <Partition k={p.partition_key} /></div>) : <NR kind="none" />) : <NR />],
        ]} />
        <div>
          <h3 class="sub-h">Inspect</h3>
          {h.invocation ? <Copy cmd={cmd.holdInspect(h.invocation)} /> : <Copy cmd={cmd.recoveryList()} />}
          <h3 class="sub-h">Resolve (one of)</h3>
          {res.length ? (
            <ul class="resolutions">{res.map(r => {
              const info = RESOLUTION[r];
              const c = cmd.resolve(r, h);
              return (
                <li key={r}>
                  <b>{info?.label ?? `Other: ${r}`}</b>
                  <p class="muted">{info?.consequence ?? "This export names a resolution this app does not know; see the recovery runbook."}</p>
                  {c ? <Copy cmd={c} /> : <p class="faint">The exact command needs the native identity, which is not exported for this hold.</p>}
                </li>
              );
            })}</ul>
          ) : <p><NR kind="not exported" title="Allowed resolutions are not exported for this hold" /></p>}
          <p class="faint">Commands run on an authorized host and are refused there if stale. $NAMESPACE, $INCARNATION, $ACTOR and $REASON come from <span class="mono">rflow recovery authority</span> and the operator.</p>
        </div>
      </div>
    </Card>
  );
}
