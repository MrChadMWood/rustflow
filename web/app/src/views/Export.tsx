import { useEffect, useState } from "preact/hooks";
import { useApp } from "../app/context.ts";
import { href } from "../app/router.ts";
import { Card, Head, KV, NR } from "../components/ui.tsx";
import { bytes, count, dateTime, humanize, shortId } from "../model/format.ts";
import { COVERAGE_TEXT } from "../model/status.ts";

export function ExportView() {
  const app = useApp();
  const r = app.root;
  const [trace, setTrace] = useState(app.src.requests());
  useEffect(() => { const t = setInterval(() => setTrace(app.src.requests()), 1000); return () => clearInterval(t); }, []);
  const derived = r.derived;
  const totalBytes = trace.reduce((s, x) => s + x.bytes, 0);
  return (
    <>
      <Head crumbs={[[r.namespace, href.overview()], ["Export"]]} title="Export" sub="What this page set was built from. Every file read is verified by size and SHA-256 against the pinned generation." />
      <div class="grid g-main">
        <div class="stack">
          <Card title="Generation">
            <KV rows={[
              ["Format", `${r.format.name} ${r.format.version}`],
              ["Generation", <span class="mono">{r.id}</span>],
              ["Namespace", <span class="mono">{r.namespace}</span>],
              ["Captured (cut)", dateTime(r.captured_at)],
              ["Published", r.published_at ? dateTime(r.published_at) : <NR />],
              ["Previous generation", r.previous_generation ? <span class="mono">{r.previous_generation}</span> : <NR />],
              ["Window", r.window ? `${dateTime(r.window.from)} → ${dateTime(r.window.to)}` : <NR />],
              ["Cut kind", humanize(r.cut.kind)],
              ["Cut digest", <span class="mono" title={r.cut.digest}>{shortId(r.cut.digest, 28)}</span>],
            ]} />
          </Card>
          <Card title={`Sources · ${r.cut.sources.length}`} flush>
            <table>
              <thead><tr><th scope="col">Deployment</th><th scope="col">Backend</th><th scope="col">Read cut</th><th scope="col">Captured</th><th scope="col">Counts</th></tr></thead>
              <tbody>{r.cut.sources.map((s, i) => (
                <tr key={i}><td class="mono" title={s.deployment.id}>{shortId(s.deployment.id ?? "", 14)}</td><td>{s.backend}</td><td class="mono" title={s.read_cut}>{shortId(s.read_cut, 18)}</td><td class="num">{dateTime(s.captured_at)}</td>
                  <td>{s.counts ? Object.entries(s.counts).map(([k, v]) => `${humanize(k)} ${count(v)}`).join(" · ") : <NR />}</td></tr>
              ))}</tbody>
            </table>
            {r.cut.sources.length > 1 && r.coverage.cross_source_order && <p class="gap-note pad">Cross-source order: {COVERAGE_TEXT[r.coverage.cross_source_order] ?? r.coverage.cross_source_order}. Each source has its own cut; events from different sources are not ordered against each other.</p>}
          </Card>
          <Card title="Collections" flush>
            <table>
              <thead><tr><th scope="col">Collection</th><th scope="col" class="r">Rows</th></tr></thead>
              <tbody>{Object.entries(r.collections).sort().map(([k, v]) => <tr key={k}><td>{humanize(k)}</td><td class="r num">{count(v.total)}</td></tr>)}</tbody>
            </table>
          </Card>
        </div>
        <div class="stack">
          <Card title="Coverage">
            <p class="muted">What this export claims to be complete. Anything not complete is shown as not evaluated, never as none.</p>
            <KV rows={Object.entries(r.coverage).sort().map(([k, v]) => [humanize(k), <span class={v === "complete" || v === "complete_within_window" ? "ok-ink" : "warn-ink"}>{COVERAGE_TEXT[v] ?? `Other: ${v}`}</span>])} />
          </Card>
          <Card title="Derived indexes">
            <KV rows={[
              ["ID index", derived.id_index ? Object.keys(derived.id_index).join(", ") : <NR kind="not exported" />],
              ["Search", derived.search ? `${derived.search.shards.length} shards` : <>built in the browser (<NR kind="not exported" />)</>],
              ["Facets", derived.facets ? Object.keys(derived.facets).join(", ") : <NR kind="not exported" />],
              ["Lineage", derived.lineage ? `${count(derived.lineage.total)} segments` : <>built in the browser (<NR kind="not exported" />)</>],
              ["Rollups", derived.rollups ? Object.keys(derived.rollups).join(", ") : <NR kind="not exported" />],
            ]} />
            <p class="faint">Derived indexes are rebuildable views of the canonical collections; they never add facts.</p>
          </Card>
          <Card title={`Files read this session · ${trace.length}`}>
            <p class="muted">{bytes(totalBytes)} verified. The app sends only same-origin GET requests and never writes.</p>
            <ul class="trace" tabIndex={0} aria-label="Files read, newest first">{trace.slice(-30).reverse().map((t, i) => <li key={i} class="mono"><span>{t.path.split("/").pop()}</span> <span class="faint">{bytes(t.bytes)} · {Math.round(t.ms)} ms</span></li>)}</ul>
          </Card>
        </div>
      </div>
    </>
  );
}
