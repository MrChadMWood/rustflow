import { useApp, useAsync, type App } from "../app/context.ts";
import { href, refParam } from "../app/router.ts";
import { PartitionGrid, PartitionLegend, PartitionMatrix, type PCell } from "../components/charts.tsx";
import { AssetName, Card, Copy, Empty, Head, KV, NR, Partition, RefLink, Show, St, Tabs, V } from "../components/ui.tsx";
import { cmd } from "../model/commands.ts";
import { status as statusInfo } from "../model/status.ts";
import * as data from "../model/data.ts";
import { ago, bytes, count, dateTime, humanize, partitionLabel, shortId } from "../model/format.ts";
import type { Asset, AssetDeclared, AssetStatusRow, AssetStructure, AssetSummary, CheckResult, CoverageRecord, Materialization, Partition as PRow, SchemaObservation } from "../source/types.ts";

// Newest records only: one relation page each, and the newest 2,000
// partitions, so an asset page reads a bounded number of files.
const PAGE = 500, PARTITIONS = 2000;

async function loadAsset(app: App, id: string) {
  const asset = await app.src.get<Asset>({ type: "asset", id });
  if (!asset) return null;
  // The derived summary carries the newest rows of every relation and the
  // asset's status in one file, so the page reads index, asset and summary.
  const summary = await app.src.derived<AssetSummary>(asset.summary, "asset_summary");
  const rel = <T,>(name: string, max: number) => {
    const s = summary?.relations[name];
    // Newest rows only; `complete` says whether every row is shown.
    if (s) return Promise.resolve({ rows: (s.rows as T[]).slice(0, max), total: s.total, complete: s.complete && s.rows.length <= max });
    if (summary && !asset.links?.[name]) return Promise.resolve(null);
    return app.src.relatedAll<T>(asset, name, max);
  };
  const [, mats, covs, parts, checks, schema] = await Promise.all([
    null as AssetStatusRow | null,
    rel<Materialization>("materializations", PAGE),
    rel<CoverageRecord>("coverage_records", PAGE),
    rel<PRow>("partitions", PARTITIONS),
    rel<CheckResult>("check_results", PAGE),
    rel<SchemaObservation>("schema_history", 200),
  ]);
  // Partition status: exported relation, or (when absent) the keys of accepted
  // materializations only. Unaccepted states are then not evaluated.
  let partitions: PRow[] | null = parts?.rows ?? null;
  let partitionsDerived = false;
  if (!partitions && mats && asset.partitioning && asset.partitioning.dimensions.length) {
    partitionsDerived = true;
    const seen = new Map<string, PRow>();
    for (const m of mats.rows) if (m.partition_key != null && !seen.has(m.partition_key)) {
      seen.set(m.partition_key, { type: "partition", asset: { type: "asset", id }, key: m.partition_key, state: "materialized", latest: { type: "materialization", id: m.id }, attempt: m.attempt ?? null, accepted_at: m.accepted_at ?? null });
    }
    partitions = [...seen.values()].sort((a, b) => (a.key < b.key ? 1 : -1));
  }
  const status = summary?.status ?? await statusFor(app, asset, partitions, partitionsDerived, checks?.rows ?? null);
  return { asset, status, mats, covs, partitions, partitionsDerived, checks, schema };
}
const SMALL_ROLLUP = 500;
const D10 = ["held", "failed", "check_failed", "running", "check_warning"];

/** The exported asset_status row when the rollup is small; otherwise the same
 *  D10 worst-of computed from this asset's own records, so an asset page never
 *  reads the status of every asset. */
async function statusFor(app: App, asset: Asset, parts: PRow[] | null, partsDerived: boolean, checks: CheckResult[] | null): Promise<AssetStatusRow | null> {
  const listing = app.root.derived.rollups?.asset_status;
  if (!listing || listing.total <= SMALL_ROLLUP) return (await data.assetStatus(app)).data.find(r => r.asset.id === asset.id) ?? null;
  const holds = await data.holds(app);
  const ref = { type: "asset", id: asset.id };
  if (asset.kind === "observed_dataset") return { asset: ref, health: "observed", reason: { code: "observed_dataset" } };
  const hold = holds?.rows.find(h => h.state === "open" && h.scope.asset?.id === asset.id);
  const latest = new Map<string, CheckResult>();
  for (const c of checks ?? []) if (!latest.has(c.check)) latest.set(c.check, c);
  const failedPart = partsDerived ? undefined : parts?.find(p => p.state === "failed");
  const runningPart = partsDerived ? undefined : parts?.find(p => p.state === "running");
  const errCheck = [...latest.values()].find(c => c.outcome === "failed" && c.severity === "error");
  const warnCheck = [...latest.values()].find(c => c.outcome === "failed" && c.severity === "warn");
  const signals: [string, { code: string; summary: string | null }][] = [];
  if (hold) signals.push(["held", { code: "open_recovery_hold", summary: hold.summary ?? null }]);
  if (failedPart) signals.push(["failed", { code: "failed_partition", summary: `Partition ${failedPart.key} failed` }]);
  if (errCheck) signals.push(["check_failed", { code: "failing_error_check", summary: `${errCheck.check} failed` }]);
  if (runningPart) signals.push(["running", { code: "materializing", summary: `Partition ${runningPart.key} is running` }]);
  if (warnCheck) signals.push(["check_warning", { code: "failing_warn_check", summary: `${warnCheck.check} warned` }]);
  signals.sort((a, b) => D10.indexOf(a[0]) - D10.indexOf(b[0]));
  const known = holds != null && checks != null && parts != null && !partsDerived;
  const [health, reason] = signals[0] ?? (known ? ["healthy", { code: "no_failing_signal", summary: null }] : ["unknown", { code: "signals_not_evaluated", summary: null }]);
  const passed = [...latest.values()].filter(c => c.outcome === "passed").length;
  return { asset: ref, health, reason, checks: checks ? { total: latest.size, passed } : null };
}

type Loaded = NonNullable<Awaited<ReturnType<typeof loadAsset>>>;

export function AssetView({ id, tab, params }: { id: string; tab: string; params: URLSearchParams }) {
  const app = useApp();
  const a = useAsync(() => loadAsset(app, id), [id]);
  return (
    <Show a={a} what="Reading the asset">{d => {
      if (!d) return <><Head crumbs={[["Catalog", href.catalog()]]} title={<AssetName id={id} />} /><Empty>This export has no asset with this ID.</Empty></>;
      const { asset, status } = d;
      const tabs = [
        { id: "overview", label: "Overview", href: href.asset(id) },
        { id: "partitions", label: "Partitions", href: href.asset(id, "partitions"), n: d.partitions?.length ?? null },
        { id: "history", label: "History", href: href.asset(id, "history"), n: d.mats ? d.mats.total + (d.covs?.total ?? 0) : null },
        { id: "checks", label: "Checks", href: href.asset(id, "checks"), n: d.checks?.total ?? null },
        { id: "schema", label: "Schema", href: href.asset(id, "schema") },
        ...(asset.structure?.length ? [{ id: "roles", label: "Roles", href: href.asset(id, "roles"), n: roleNames(asset.structure).length }] : []),
      ];
      return (
        <>
          <Head crumbs={[[app.root.namespace, href.overview()], ["Catalog", href.catalog()], [asset.group ?? "asset"]]}
            title={<AssetName id={asset.key ?? asset.id} />}
            sub={<>{asset.kind === "observed_dataset" ? "Observed dataset" : "Asset"}{asset.description ? " · " + asset.description : ""}</>}
            actions={<>
              {status && <St code={status.health} title={status.reason?.summary ?? undefined} />}
              <a class="btn" href={href.lineage({ focus: refParam({ type: "asset", id }), depth: "2" })}>Lineage ↗</a>
            </>} />
          {status?.reason?.summary && <p class="health-reason"><b>Why:</b> {status.reason.summary}</p>}
          {status?.health === "unknown" && <p class="gap-note">Health is unknown: recovery holds, checks or unaccepted work are not evaluated by this export, so a healthy state cannot be claimed.</p>}
          <Tabs tabs={tabs} current={tab} />
          {tab === "overview" && <Overview d={d} />}
          {tab === "partitions" && <Partitions d={d} selected={params.get("p")} />}
          {tab === "history" && <History d={d} />}
          {tab === "checks" && <Checks d={d} />}
          {tab === "schema" && <Schema d={d} />}
          {tab === "roles" && <Roles asset={asset} />}
        </>
      );
    }}</Show>
  );
}

function Overview({ d }: { d: Loaded }) {
  const { cut } = useApp();
  const { asset, status } = d;
  const latest = d.mats?.rows[0] ?? null;
  return (
    <div class="grid g-main">
      <div class="stack">
        <Card title="Partition coverage">
          {asset.partitioning == null ? <NR kind="unknown" title="Partitioning is not recorded for this asset." />
            : !asset.partitioning.dimensions.length ? <p>Unpartitioned: each materialization replaces the whole asset.</p>
            : d.partitions ? <><Counts parts={d.partitions} /><PartitionGrid cells={d.partitions.slice(0, 120).map(p => ({ key: p.key, state: p.state, consumption: p.consumption }))} onPick={k => { location.hash = href.asset(asset.id, "partitions", { p: k }); }} /><PartitionLegend /></>
            : <NR kind="not exported" />}
          {d.partitionsDerived && <p class="gap-note">Partition states come from accepted materializations only; failed, running and missing partitions are not evaluated by this export.</p>}
        </Card>
        <Card title="Latest materializations" flush aside={<a class="link" href={href.asset(asset.id, "history")}>All history →</a>}>
          <MatTable rows={(d.mats?.rows ?? []).slice(0, 8)} cut={cut} />
        </Card>
      </div>
      <div class="stack">
        <Card title="About">
          <KV rows={[
            ["Key", asset.key ? <span class="mono">{asset.key}</span> : <span>no human key; binding <span class="mono" title={asset.id}>{shortId(asset.id, 24)}</span></span>],
            ["Kind", asset.kind ? humanize(asset.kind) : <NR />],
            ["Group", <V v={asset.group} />],
            ...(asset.declared?.description ? [["Description", <span data-testid="asset-description">{asset.declared.description} <Declared d={asset.declared} /></span>] as [string, preact.ComponentChildren]] : []),
            ["Owners", asset.declared?.owners ? <span data-testid="asset-owners">{asset.declared.owners.map((o, i) => <span key={o.name}>{i > 0 && ", "}<span class="mono">{o.name}</span>{o.type ? <span class="faint"> ({o.type})</span> : null}</span>)} <Declared d={asset.declared} /></span>
              : asset.owners ? asset.owners.join(", ") || <NR kind="none" /> : <NR />],
            ["Partitioning", asset.partitioning ? (asset.partitioning.dimensions.length ? asset.partitioning.dimensions.map(x => `${x.name}${x.kind ? " (" + humanize(x.kind) + (x.timezone ? ", " + x.timezone : "") + ")" : ""}`).join(" × ") : "unpartitioned") : <NR />],
            ["Producer", asset.producer ? <RefLink r={asset.producer} /> : latest?.producer ? <RefLink r={{ type: "task", id: latest.producer.task, deployment: latest.producer.deployment }} /> : asset.kind === "observed_dataset" ? "external" : <NR />],
            ["Consumers", asset.consumers ? (asset.consumers.length ? asset.consumers.map((c, i) => <span key={i}>{i > 0 && ", "}<RefLink r={c} /></span>) : <NR kind="none" />) : <NR />],
            ...(asset.structure && roleNames(asset.structure).length ? [["Roles", <a class="link mono" href={href.asset(asset.id, "roles")}>{roleNames(asset.structure).join(", ")}</a>] as [string, preact.ComponentChildren]] : []),
            ["Tags", asset.declared?.tags ? <span data-testid="asset-tags">{asset.declared.tags.map(t => <span class="tag" key={t.key}>{t.value === undefined ? t.key : `${t.key}: ${t.value}`}</span>)} <Declared d={asset.declared} /></span>
              : asset.tags ? (asset.tags.length ? asset.tags.map(t => <span class="tag" key={t}>{t}</span>) : <NR kind="none" />) : <NR />],
            ["Code", asset.code?.ref ? <span class="mono">{asset.code.ref}{asset.code.revision ? " @ " + asset.code.revision : ""}</span> : <NR />],
            ["Evidence source", asset.lineage_source ? humanize(asset.lineage_source) : <NR />],
          ]} />
        </Card>
        <Card title="Latest version">
          {latest ? <KV rows={[
            ["Materialization", <span class="mono" title={latest.id}>{shortId(latest.id, 24)}</span>],
            ["Version", <V v={latest.version} mono />],
            ["Partition", <Partition k={latest.partition_key} />],
            ["Data changed", latest.data_changed == null ? <NR /> : latest.data_changed ? "yes" : "no (same content)"],
            ["Accepted", latest.accepted_at ? `${dateTime(latest.accepted_at)} · ${ago(latest.accepted_at, cut)}` : <NR />],
            ["Producer", latest.producer ? <RefLink r={latest.producer} /> : <NR />],
            ["Run", latest.run ? <RefLink r={latest.run} /> : latest.producer?.type === "invocation" ? <RefLink r={{ type: "run", id: latest.producer.run, deployment: latest.producer.deployment }} /> : <NR />],
            ["Rows", latest.metadata?.rows != null ? count(latest.metadata.rows) : <NR />],
            ["Size", <V v={bytes(latest.metadata?.bytes)} />],
          ]} /> : d.mats ? <Empty>No accepted materialization in this export.</Empty> : <NR kind="not exported" />}
        </Card>
        <Card title="Checks">
          <CheckSummary status={status} checks={d.checks?.rows ?? null} />
        </Card>
      </div>
    </div>
  );
}

function Counts({ parts }: { parts: PRow[] }) {
  const c: Record<string, number> = {};
  for (const p of parts) c[p.state] = (c[p.state] ?? 0) + 1;
  return <p class="counts">{Object.entries(c).map(([k, n]) => <span key={k}><St code={k} /> {count(n)}</span>)}</p>;
}

function MatTable({ rows, cut }: { rows: (Materialization | CoverageRecord)[]; cut: number }) {
  if (!rows.length) return <p class="empty-note pad">No records.</p>;
  return (
    <table>
      <thead><tr><th scope="col">Outcome</th><th scope="col">Partition</th><th scope="col">Accepted</th><th scope="col">Version</th><th scope="col">Producer</th><th scope="col">Consumers</th><th scope="col" class="r">Rows</th><th scope="col" class="r">Size</th></tr></thead>
      <tbody>
        {rows.map(m => (
          <tr key={m.id}>
            <td>{m.type === "coverage" ? <St code={(m as CoverageRecord).outcome} /> : <St code="materialized" />}</td>
            <td><Partition k={m.partition_key} /></td>
            <td class="num muted">{m.accepted_at ? <span title={m.accepted_at}>{ago(m.accepted_at, cut)}</span> : <NR />}</td>
            <td>{m.type === "materialization" ? <V v={(m as Materialization).version} mono /> : <span class="faint">no data</span>}</td>
            <td>{m.producer ? <RefLink r={m.producer} /> : <NR />}</td>
            <td>{m.type === "materialization" ? <Applied m={m as Materialization} /> : <span class="faint">—</span>}</td>
            <td class="r num">{m.type === "materialization" ? ((m as Materialization).metadata?.rows != null ? count((m as Materialization).metadata!.rows!) : <NR />) : "0"}</td>
            <td class="r num">{m.type === "materialization" ? <V v={bytes((m as Materialization).metadata?.bytes)} /> : "0"}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

/** The consumers given a version and where it stands for each. */
function Applied({ m }: { m: Materialization }) {
  if (!m.consumers) return <NR kind="not exported" />;
  if (!m.consumers.length) return <span class="faint">none</span>;
  return <span class="consumers">{m.consumers.map((c, i) => (
    <span key={i}>{i ? ", " : ""}<RefLink r={c.consumer} label={c.consumer.id ?? undefined} /> <St code={c.state} />{c.current ? null : <span class="faint"> · generation {c.generation}</span>}</span>
  ))}</span>;
}

function Partitions({ d, selected }: { d: Loaded; selected: string | null }) {
  const { asset } = d;
  if (!asset.partitioning || !asset.partitioning.dimensions.length) return <Card title="Partitions"><p>{asset.partitioning ? "This asset is unpartitioned." : <>Partitioning is <NR /> for this asset.</>}</p></Card>;
  if (!d.partitions) return <Card title="Partitions"><p>Partition status is <NR kind="not exported" /> in this export.</p></Card>;
  const pick = (k: string) => { location.hash = href.asset(asset.id, "partitions", { p: k }); };
  const dims = asset.partitioning.dimensions;
  const two = dims.length === 2 && dims[1].values?.length;
  // An engine domain states its revision; its values are its declared keys.
  const domain = dims.length === 1 && dims[0].revision != null ? dims[0] : null;
  let body;
  if (two) {
    const cols = dims[1].values!;
    const byKey = new Map(d.partitions.map(p => [p.key, p]));
    const rows = [...new Set(d.partitions.map(p => p.key.split("|")[0]))].sort().reverse().slice(0, 60);
    body = <PartitionMatrix rows={rows} cols={cols} selected={selected} onPick={pick} cell={(r, c) => { const p = byKey.get(`${r}|${c}`); return p ? { key: p.key, state: p.state, consumption: p.consumption } as PCell : null; }} />;
  } else if (domain?.values?.length) {
    // A declared key list: every key, in domain order; a key without a
    // record is missing.
    const byKey = new Map(d.partitions.map(p => [p.key, p]));
    body = <PartitionGrid cells={domain.values.slice(0, 2000).map(k => { const p = byKey.get(k); return { key: k, state: p?.state ?? "missing", consumption: p?.consumption }; })} onPick={pick} selected={selected} />;
  } else {
    body = <PartitionGrid cells={d.partitions.slice(0, 2000).map(p => ({ key: p.key, state: p.state, consumption: p.consumption }))} onPick={pick} selected={selected} />;
  }
  const sel = selected ? d.partitions.find(p => p.key === selected) ?? (domain?.values?.includes(selected) ? { type: "partition", asset: { type: "asset", id: asset.id }, key: selected, state: "missing" } as PRow : null) : null;
  return (
    <div class="grid g-main">
      <Card title={`Partitions · ${count(domain?.values?.length ?? d.partitions.length)}`} aside={<PartitionLegend />}>
        {domain && <p class="muted" data-testid="partition-domain">Domain <span class="mono">{domain.name}</span>{domain.kind ? ` (${humanize(domain.kind)})` : ""} at revision {domain.revision}{domain.state && domain.state !== "active" ? ` · ${humanize(domain.state)}` : ""}</p>}
        {body}
        {d.partitions.length > 2000 && !two && <p class="muted">Showing the newest 2,000 of {count(d.partitions.length)} partitions.</p>}
        {d.partitionsDerived && <p class="gap-note">Only accepted materializations are exported; failed, running and missing partitions are not evaluated.</p>}
      </Card>
      <Card title={sel ? <>Partition <Partition k={sel.key} /></> : "Partition"}>
        {sel ? <PartitionDetail d={d} p={sel} /> : <p class="muted">Select a cell to see its record.</p>}
      </Card>
    </div>
  );
}

function PartitionDetail({ d, p }: { d: Loaded; p: PRow }) {
  const { cut } = useApp();
  const mat = p.latest ? d.mats?.rows.find(m => m.id === p.latest!.id) ?? d.covs?.rows.find(m => m.id === p.latest!.id) ?? null : null;
  const producer = d.asset.producer?.id ?? (mat?.producer?.task ?? null);
  return (
    <>
      <KV rows={[
        ["Key", <span class="mono">{p.key}</span>],
        ["State", <St code={p.state} />],
        ...(p.consumption ? [["Consumption", <St code={p.consumption} />] as [string, preact.ComponentChildren]] : []),
        ["Accepted", p.accepted_at ? `${dateTime(p.accepted_at)} · ${ago(p.accepted_at, cut)}` : <NR />],
        ["Record", p.latest ? <span class="mono" title={p.latest.id}>{shortId(p.latest.id!, 24)}</span> : <NR kind="none" />],
        ["Version", mat && mat.type === "materialization" ? <V v={(mat as Materialization).version} mono /> : <NR kind="none" />],
        ["Run", mat?.run ? <RefLink r={mat.run} /> : mat?.producer ? <RefLink r={{ type: "run", id: mat.producer.run, deployment: mat.producer.deployment }} /> : <NR />],
        ["Attempt", p.attempt ? <span class="mono" title={p.attempt.id}>{shortId(p.attempt.id!)}</span> : <NR />],
      ]} />
      {producer && <><h3 class="sub-h">Rebuild (run on an authorized host)</h3><Copy cmd={cmd.rerunDry(producer)} /></>}
    </>
  );
}

function History({ d }: { d: Loaded }) {
  const { cut } = useApp();
  if (!d.mats && !d.covs) return <Card title="History"><p>History is <NR kind="not exported" /> in this export.</p></Card>;
  const rows = [...(d.mats?.rows ?? []), ...(d.covs?.rows ?? [])].sort((a, b) => (b.accepted_at ?? "").localeCompare(a.accepted_at ?? ""));
  return (
    <Card title={`Materializations and completion records · ${count(rows.length)}`} flush>
      <MatTable rows={rows.slice(0, 500)} cut={cut} />
      {rows.length > 500 && <p class="muted pad">Showing the newest 500.</p>}
      {!d.covs && <p class="gap-note pad">Completed-empty records are not exported; only materializations are listed.</p>}
    </Card>
  );
}

function CheckSummary({ status, checks }: { status: AssetStatusRow | null; checks: CheckResult[] | null }) {
  if (!checks) return <p>Check results are <NR kind="not evaluated" /> in this export.</p>;
  if (!checks.length) return <p class="muted">No check results for this asset.</p>;
  const latest = new Map<string, CheckResult>();
  for (const c of checks) if (!latest.has(c.check)) latest.set(c.check, c);
  return (
    <ul class="checks">
      {[...latest.values()].map(c => (
        <li key={c.check}><St code={checkCode(c)} /> <span class="mono">{c.check}</span> <span class="faint">{c.severity ?? ""}</span>{c.detail ? <div class="d">{c.detail}</div> : null}</li>
      ))}
      {status?.checks && <li class="faint">{status.checks.passed}/{status.checks.total} passing on the latest evaluation</li>}
    </ul>
  );
}

/** A result's status word: a failed warn check warns, and a check that was
 *  not evaluated says why (the task could not evaluate it, or reported
 *  nothing for it); it is never shown as passing. */
function checkCode(c: CheckResult): string {
  if (c.outcome === "failed" && c.severity === "warn") return "check_warning";
  if (c.outcome !== "unavailable") return c.outcome;
  return c.verdict === "error" ? "check_error" : c.verdict === "not_run" ? "not_run" : "not_evaluated";
}

function Checks({ d }: { d: Loaded }) {
  const { cut } = useApp();
  if (!d.checks) return <Card title="Checks"><p>Check results are <NR kind="not evaluated" /> in this export. Checks are separate from task success and are never inferred from it.</p></Card>;
  const names = [...new Set(d.checks.rows.map(c => c.check))];
  return (
    <>
      <div class="grid g-3">
        {names.map(n => {
          const rs = d.checks!.rows.filter(c => c.check === n);
          return (
            <Card key={n} title={<span class="mono">{n}</span>} aside={rs[0]?.severity ?? ""}>
              <span class="pstrip checks-strip" role="img" aria-label={`${n}: ${rs.filter(r => r.outcome === "passed").length} of ${rs.length} passed`}>
                {rs.slice(0, 40).reverse().map(r => <i key={r.id} class={r.outcome === "passed" ? "p-materialized" : r.outcome === "unavailable" ? "p-missing" : r.severity === "warn" ? "p-warn" : "p-failed"} title={`${partitionLabel(r.partition_key) ?? "whole asset"} · ${statusInfo(checkCode(r)).label}`} />)}
              </span>
              <p class="muted">{rs.filter(r => r.outcome === "passed").length} of {rs.length} passed</p>
            </Card>
          );
        })}
      </div>
      <Card title="Results" flush class="section">
        {d.checks.rows.length ? (
          <table>
            <thead><tr><th scope="col">Check</th><th scope="col">Partition</th><th scope="col">Outcome</th><th scope="col">Severity</th><th scope="col">Evaluated</th><th scope="col">Value / detail</th></tr></thead>
            <tbody>{d.checks.rows.slice(0, 300).map(c => (
              <tr key={c.id}><td class="mono">{c.check}</td><td><Partition k={c.partition_key} /></td><td><St code={checkCode(c)} /></td><td>{c.severity ?? <NR />}</td><td class="num muted">{c.evaluated_at ? ago(c.evaluated_at, cut) : <NR />}</td><td>{c.value ?? c.detail ?? <span class="faint">—</span>}</td></tr>
            ))}</tbody>
          </table>
        ) : <p class="empty-note pad">No check results for this asset.</p>}
      </Card>
    </>
  );
}

function Schema({ d }: { d: Loaded }) {
  const { cut } = useApp();
  if (!d.schema) return <Card title="Schema"><p>Schema observations are <NR kind="not exported" /> in this export. RustFlow does not infer schemas.</p></Card>;
  if (!d.schema.rows.length) return <Card title="Schema"><p>No schema evidence is retained for this asset; RustFlow does not infer schemas.</p></Card>;
  const [cur, prev] = d.schema.rows;
  const before = new Map((prev?.fields ?? []).map(f => [f.name, f.type ?? null]));
  return (
    <div class="grid g-main">
      <Card title="Current schema" aside={cur.observed_at ? `observed ${ago(cur.observed_at, cut)}` : undefined} flush>
        {cur.format === "npy/1" ? <KV rows={[["dtype", <span class="mono">{cur.dtype ?? <NR />}</span>], ["Shape", cur.shape ? <span class="mono">{cur.shape.join(" × ")}</span> : <NR />]]} /> :
        <table data-testid="asset-schema">
          <thead><tr><th scope="col">Field</th><th scope="col">Type</th><th scope="col">Nullable</th><th scope="col">Change</th></tr></thead>
          <tbody>
            {cur.fields.map(f => <tr key={f.name}><td class="mono">{f.name}</td><td class="mono">{f.type ?? <NR />}</td><td>{f.nullable == null ? <NR /> : f.nullable ? "yes" : "no"}</td><td>{!prev ? "" : !before.has(f.name) ? <span class="ok-ink">added</span> : before.get(f.name) !== (f.type ?? null) ? <span class="warn-ink">changed from {before.get(f.name)}</span> : ""}</td></tr>)}
            {prev && [...before.keys()].filter(n => !cur.fields.some(f => f.name === n)).map(n => <tr key={n}><td class="mono">{n}</td><td class="mono">{before.get(n)}</td><td></td><td class="fail-ink">removed</td></tr>)}
          </tbody>
        </table>}
      </Card>
      <Card title="Observations">
        <ul class="timeline" data-testid="asset-schema-history">{d.schema.rows.map(s => <li key={s.id}><b>{s.observed_at ? dateTime(s.observed_at) : <NR />}</b> · {s.format === "npy/1" ? `dtype ${s.dtype ?? "?"}` : `${s.fields.length} fields`}{s.rows != null ? ` · ${count(s.rows)} rows` : ""}{s.digest ? <span class="mono faint" title={s.digest}> · {shortId(s.digest)}</span> : null}{s.provenance ? <span class="faint"> · {s.provenance}</span> : null}</li>)}</ul>
      </Card>
    </div>
  );
}


/** Marks a field as the plan declared it: what its author wrote, never inferred. */
function Declared({ d }: { d: AssetDeclared }) {
  return <span class="faint" title={`Declared in plan revision ${d.revision}`}>declared</span>;
}

const roleNames = (structure: AssetStructure[]) => [...new Set(structure.flatMap(s => Object.keys(s.roles)))].sort();
const ORIGIN: Record<string, string> = { python: "Python annotation", yaml: "YAML binding" };

/** Declared roles (structural columns): each role with its columns, and the
 *  task parameters bound to the asset with the roles each one uses for which
 *  clause (match, filter, order, group, write, requires). One card
 *  per deployment and plan revision, since roles may differ between them. */
function Roles({ asset }: { asset: Asset }) {
  const structure = asset.structure ?? [];
  if (!structure.length) return <Card title="Roles"><p>No plan in this export declares roles for this asset.</p></Card>;
  return (
    <div class="stack">
      {structure.map((s, i) => {
        const roles = Object.entries(s.roles).sort(([a], [b]) => (a < b ? -1 : 1));
        const bound = [...s.bound].sort((a, b) => (a.task.id ?? "").localeCompare(b.task.id ?? "") || a.parameter.localeCompare(b.parameter));
        const usedBy = (role: string) => bound.flatMap(b => Object.entries(b.uses).filter(([, rs]) => rs.includes(role)).map(([name]) => ({ b, name })));
        const id = `roles-${i}`;
        return (
          <Card key={`${s.deployment.id}:${s.revision}`} id={id} title={structure.length > 1 ? <>Roles · revision <span class="mono" title={s.revision}>{shortId(s.revision, 16)}</span></> : "Roles and columns"}
            aside={<>Deployment <RefLink r={s.deployment} label={shortId(s.deployment.id ?? "", 20)} />{structure.length > 1 ? null : <> · revision <span class="mono" title={s.revision}>{shortId(s.revision, 16)}</span></>}</>} flush>
            <table class="roles">
              <caption class="sr-only">Roles of {asset.key ?? asset.id} and the columns that fill them</caption>
              <thead><tr><th scope="col">Role</th><th scope="col">Columns</th><th scope="col">Used by</th></tr></thead>
              <tbody>{roles.map(([role, cols]) => {
                const users = usedBy(role);
                return (
                  <tr key={role}>
                    <th scope="row" class="mono role">{role}</th>
                    <td>{cols.map(c => <code class="col" key={c}>{c}</code>)}</td>
                    <td>{users.length ? users.map(({ b, name }, k) => <span key={k}>{k > 0 && ", "}<RefLink r={b.task} label={b.task.id ?? undefined} /><span class="mono">.{b.parameter}</span> <span class="faint">for</span> <span class="mono">{name}</span></span>) : <span class="faint">no task states it</span>}</td>
                  </tr>
                );
              })}</tbody>
            </table>
            <h3 class="sub-h pad">Bound by tasks</h3>
            {bound.length ? (
              <table class="bindings">
                <caption class="sr-only">Task parameters bound to {asset.key ?? asset.id}</caption>
                <thead><tr><th scope="col">Task</th><th scope="col">Parameter</th><th scope="col">Uses</th><th scope="col">Uses stated in</th></tr></thead>
                <tbody>{bound.map(b => {
                  const uses = Object.entries(b.uses).sort(([x], [y]) => (x < y ? -1 : 1));
                  return (
                    <tr key={`${b.task.id}.${b.parameter}`}>
                      <td><RefLink r={b.task} label={b.task.id ?? undefined} /></td>
                      <td class="mono">{b.parameter}</td>
                      <td>{uses.length ? uses.map(([name, rs], k) => <span class="use" key={name}>{k > 0 && <br />}<span class="mono">{name}</span> → <span class="mono role">{rs.join(", ")}</span></span>) : <span class="faint">none stated</span>}</td>
                      <td>{ORIGIN[b.uses_origin] ?? <span class="faint">not stated</span>}</td>
                    </tr>
                  );
                })}</tbody>
              </table>
            ) : <p class="empty-note pad">No task binds this asset in this revision.</p>}
          </Card>
        );
      })}
    </div>
  );
}
