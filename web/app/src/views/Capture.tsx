// Capture (CAP-06): sources with their polls and schema history, consumers
// with the versions they were given, and imported OpenLineage events.
// Read-only; an imported event is an observation, never native authority.
import { useApp, useAsync, type App } from "../app/context.ts";
import { href } from "../app/router.ts";
import { Card, Empty, Head, KV, NR, Partition, RefLink, Show, St, Tabs } from "../components/ui.tsx";
import * as data from "../model/data.ts";
import { ago, count, dateTime, humanize, shortId } from "../model/format.ts";
import type { Application, Consumer, LineageClaim, LineageImport, LineageOccurrence, Source, SourcePoll } from "../source/types.ts";

const RELATED = 500;

async function load(app: App) {
  const [sources, consumers, imports] = await Promise.all([data.sources(app), data.consumers(app), data.lineageImports(app)]);
  return { sources, consumers, imports };
}

export function CaptureView({ params }: { params: URLSearchParams }) {
  const app = useApp();
  const tab = params.get("tab") ?? "sources";
  const a = useAsync(() => load(app), []);
  return (
    <>
      <Head crumbs={[[app.root.namespace, href.overview()], ["Capture"]]} title="Capture" sub="Sources and their polls, consumers and the versions they were given, and imported lineage. Read-only." />
      <Show a={a} what="Reading capture">{d => (
        <>
          <Tabs current={tab} tabs={[
            { id: "sources", label: "Sources", href: href.capture(), n: d.sources?.total ?? null },
            { id: "consumers", label: "Consumers", href: href.capture({ tab: "consumers" }), n: d.consumers?.total ?? null },
            { id: "imports", label: "Imported lineage", href: href.capture({ tab: "imports" }), n: d.imports?.total ?? null },
          ]} />
          {tab === "consumers" ? <Consumers list={d.consumers} sel={params.get("c")} />
            : tab === "imports" ? <Imports list={d.imports} sel={params.get("i")} />
            : <Sources list={d.sources} sel={params.get("s")} />}
        </>
      )}</Show>
    </>
  );
}

type Listed<T> = { rows: T[]; total: number } | null;

function Sources({ list, sel }: { list: Listed<Source>; sel: string | null }) {
  const { cut } = useApp();
  if (!list) return <p>Sources are <NR kind="not exported" /> in this export.</p>;
  if (!list.rows.length) return <Empty>No sources are recorded.</Empty>;
  const current = sel ? list.rows.find(s => s.id === sel) ?? null : list.rows.length === 1 ? list.rows[0] : null;
  return (
    <div class="stack">
      <Card title="Sources" flush>
        <table>
          <thead><tr><th scope="col">Source</th><th scope="col">Task</th><th scope="col" class="r">Revision</th><th scope="col">Cursor</th><th scope="col" class="r">Polls</th><th scope="col" class="r">Landed</th><th scope="col">Changed</th></tr></thead>
          <tbody>{list.rows.map(s => (
            <tr key={s.id} class={current?.id === s.id ? "sel" : ""}>
              <td><a class="link mono" href={href.capture({ s: s.id })} aria-current={current?.id === s.id ? "true" : undefined}>{s.id}</a></td>
              <td class="mono">{s.task ?? <NR />}</td>
              <td class="r num">{count(s.revision)}</td>
              <td class="mono">{s.cursor ?? <NR kind="none" />}</td>
              <td class="r num">{count(s.counts.polls ?? 0)}</td>
              <td class="r num">{count(s.counts.landed ?? 0)}</td>
              <td class="num muted">{s.changed_at ? ago(s.changed_at, cut) : <NR />}</td>
            </tr>
          ))}</tbody>
        </table>
      </Card>
      <Card title={current ? <span class="mono">{current.id}</span> : "Polls"}>
        {current ? <SourceDetail s={current} /> : <p class="muted">Select a source to see its polls and schema history.</p>}
      </Card>
    </div>
  );
}

function SourceDetail({ s }: { s: Source }) {
  const app = useApp();
  const polls = useAsync(() => app.src.relatedAll<SourcePoll>(s, "polls", RELATED), [s.id]);
  return (
    <>
      <KV rows={[
        ["Revision", count(s.revision)],
        ["Cursor", s.cursor ? <span class="mono">{s.cursor}</span> : <NR kind="none" />],
        ["Flow", s.flow ?? <NR />],
        ["Schema", s.schema ? <span class="mono" title={s.schema}>{shortId(s.schema, 24)}</span> : <NR kind="none" />],
        ["Polls", Object.entries(s.counts).filter(([k]) => k !== "polls" && k !== "landed").map(([k, v]) => `${humanize(k)} ${count(v)}`).join(" · ")],
      ]} />
      <h3>Schema history</h3>
      {!s.schema_history.length ? <p class="muted">No schema reported.</p> : (
        <ol class="schema-history">{s.schema_history.map(h => (
          <li key={h.revision}>
            <span class="num">poll {h.revision}</span> <span class="muted">{h.accepted_at ? dateTime(h.accepted_at) : null}</span>
            {h.fields ? <span class="mono"> · {h.fields.map(f => `${f.name}: ${f.type}`).join(", ")}</span> : null}
          </li>
        ))}</ol>
      )}
      <h3>Polls</h3>
      <Show a={polls} what="Reading polls">{p => !p ? <p>Polls are <NR kind="not exported" />.</p> : !p.rows.length ? <p class="muted">No polls recorded.</p> : (
        <div class="table-wrap"><table class="polls">
          <thead><tr><th scope="col" class="r">Revision</th><th scope="col">Coverage</th><th scope="col">Run</th><th scope="col">Cursor</th><th scope="col">Range</th><th scope="col" class="r">Landed</th><th scope="col">Accepted</th></tr></thead>
          <tbody>{p.rows.map(x => (
            <tr key={x.id}>
              <td class="r num">{x.revision}</td>
              <td>{humanize(x.coverage)}{x.schema_changed ? <span class="warn-ink"> · schema changed</span> : null}{x.gap != null ? <span class="warn-ink"> · gap</span> : null}{x.reason ? <span class="faint"> · {x.reason}</span> : null}</td>
              <td>{x.run ? <RefLink r={x.run} label={x.run.id ?? undefined} /> : x.actor ? <span class="faint">{x.actor}</span> : <NR />}</td>
              <td class="mono">{x.cursor ?? <NR kind="none" />}</td>
              <td class="mono">{x.range != null ? JSON.stringify(x.range) : <NR kind="none" />}</td>
              <td class="r num">{count(x.landed)}</td>
              <td class="num muted">{dateTime(x.accepted_at)}</td>
            </tr>
          ))}</tbody>
        </table></div>
      )}</Show>
    </>
  );
}

function Consumers({ list, sel }: { list: Listed<Consumer>; sel: string | null }) {
  if (!list) return <p>Consumers are <NR kind="not exported" /> in this export.</p>;
  if (!list.rows.length) return <Empty>No consumers are recorded.</Empty>;
  const current = sel ? list.rows.find(c => c.id === sel) ?? null : list.rows.length === 1 ? list.rows[0] : null;
  return (
    <div class="stack">
      <Card title="Consumers" flush>
        <table>
          <thead><tr><th scope="col">Consumer</th><th scope="col">Asset</th><th scope="col" class="r">Generation</th><th scope="col" class="r">Pending</th><th scope="col" class="r">Admitted</th><th scope="col" class="r">Consumed</th><th scope="col" class="r">Skipped</th></tr></thead>
          <tbody>{list.rows.map(c => (
            <tr key={c.id} class={current?.id === c.id ? "sel" : ""}>
              <td><a class="link mono" href={href.capture({ tab: "consumers", c: c.id })} aria-current={current?.id === c.id ? "true" : undefined}>{c.id}</a></td>
              <td><RefLink r={c.asset} /></td>
              <td class="r num">{c.generation}</td>
              <td class="r num">{count(c.counts.pending)}</td>
              <td class="r num">{count(c.counts.admitted)}</td>
              <td class="r num">{count(c.counts.confirmed)}</td>
              <td class="r num">{count(c.counts.skipped)}</td>
            </tr>
          ))}</tbody>
        </table>
      </Card>
      <Card title={current ? <span class="mono">{current.id}</span> : "Applications"}>
        {current ? <ConsumerDetail c={current} /> : <p class="muted">Select a consumer to see the versions it was given.</p>}
      </Card>
    </div>
  );
}

function ConsumerDetail({ c }: { c: Consumer }) {
  const app = useApp();
  const apps = useAsync(() => app.src.relatedAll<Application>(c, "applications", RELATED), [c.id]);
  return (
    <>
      <KV rows={[
        ["Task", <span class="mono">{c.task}</span>],
        ["Parameter", <span class="mono">{c.parameter}</span>],
        ["Versions", c.versions ? humanize(c.versions) : <NR />],
        ["Order", c.order ? humanize(c.order) : <NR />],
        ["Start", c.start ? dateTime(c.start) : <NR kind="none" />],
        ["Limit", c.limit != null ? count(c.limit) : <NR />],
      ]} />
      <h3>Versions given</h3>
      <Show a={apps} what="Reading applications">{p => !p ? <p>Applications are <NR kind="not exported" />.</p> : !p.rows.length ? <p class="muted">No versions given yet.</p> : (
        <div class="table-wrap"><table class="applications">
          <thead><tr><th scope="col" class="r">Generation</th><th scope="col">Partition</th><th scope="col">Version</th><th scope="col">State</th><th scope="col">Run</th><th scope="col" class="r">Changed rows</th><th scope="col">Receipt</th></tr></thead>
          <tbody>{p.rows.map(x => (
            <tr key={x.id}>
              <td class="r num">{x.generation}</td>
              <td><Partition k={x.partition_key} /></td>
              <td class="mono" title={x.materialization.id}>{x.commit}</td>
              <td><St code={x.state} />{x.reason ? <span class="faint"> · {humanize(x.reason)}</span> : null}</td>
              <td>{x.run ? <RefLink r={x.run} label={x.run.id ?? undefined} /> : <span class="faint">operator</span>}</td>
              <td class="r num">{x.changed_rows != null ? count(x.changed_rows) : <NR />}</td>
              <td class="mono">{x.receipt ?? <NR kind="none" />}</td>
            </tr>
          ))}</tbody>
        </table></div>
      )}</Show>
    </>
  );
}

function Imports({ list, sel }: { list: Listed<LineageImport>; sel: string | null }) {
  if (!list) return <p>Imported lineage is <NR kind="not exported" /> in this export.</p>;
  if (!list.rows.length) return <Empty>No lineage imports are recorded.</Empty>;
  const current = sel ? list.rows.find(i => i.id === sel) ?? null : list.rows.length === 1 ? list.rows[0] : null;
  return (
    <div class="stack">
      <Card title="Imports" flush>
        <table>
          <thead><tr><th scope="col">Import</th><th scope="col">Location</th><th scope="col" class="r">Objects</th><th scope="col" class="r">Events</th><th scope="col" class="r">Invalid</th></tr></thead>
          <tbody>{list.rows.map(i => (
            <tr key={i.id} class={current?.id === i.id ? "sel" : ""}>
              <td><a class="link mono" href={href.capture({ tab: "imports", i: i.id })} aria-current={current?.id === i.id ? "true" : undefined}>{i.id}</a></td>
              <td>{humanize(i.location_kind)}</td>
              <td class="r num">{count(i.objects ?? 0)}</td>
              <td class="r num">{count(i.occurrences)}</td>
              <td class="r num">{count(i.invalid ?? 0)}</td>
            </tr>
          ))}</tbody>
        </table>
      </Card>
      <Card title={current ? <span class="mono">{current.id}</span> : "Events"}>
        {current ? <ImportDetail i={current} /> : <p class="muted">Select an import to see its events and claims.</p>}
      </Card>
    </div>
  );
}

function ImportDetail({ i }: { i: LineageImport }) {
  const app = useApp();
  const occ = useAsync(() => app.src.relatedAll<LineageOccurrence>(i, "occurrences", RELATED), [i.id]);
  const claims = useAsync(() => app.src.relatedAll<LineageClaim>(i, "claims", RELATED), [i.id]);
  return (
    <>
      <p class="gap-note">Imported events are observations from another system: they are shown as recorded and never stand for a RustFlow run, attempt or materialization.</p>
      <KV rows={Object.entries(i.claims).map(([k, v]) => [humanize(k), count(v)])} />
      <h3>Claims</h3>
      <Show a={claims} what="Reading claims">{c => !c || !c.rows.length ? <p class="muted">No claims.</p> : (
        <ul class="claims">{c.rows.map((x, n) => <li key={n}><span class="faint">{humanize(x.kind)}</span> <code>{JSON.stringify(Object.fromEntries(Object.entries(x).filter(([k]) => k !== "type" && k !== "kind")))}</code></li>)}</ul>
      )}</Show>
      <h3>Events</h3>
      <Show a={occ} what="Reading events">{o => !o ? <p>Events are <NR kind="not exported" />.</p> : !o.rows.length ? <p class="muted">No events imported.</p> : (
        <ul class="occurrences">{o.rows.map(x => (
          <li key={x.id}>
            <span class="mono">{x.id}</span> <span>{x.event_type ?? humanize(x.kind)}</span>{x.error ? <span class="warn-ink"> · {x.error}</span> : null}
            {x.event_time ? <span class="muted"> · {x.event_time}</span> : null}
            {x.text != null ? <pre class="code">{x.text}</pre> : <p class="faint">{count(x.length)} bytes, not included in the export (rflow lineage imports show --raw).</p>}
          </li>
        ))}</ul>
      )}</Show>
    </>
  );
}
