/* RustFlow web app prototype — views.
 * Reads ONLY through window.RF_SOURCE (see source.js). Hash routes keep deep
 * links working on any plain static server without rewrite rules. */
(function () {
  "use strict";
  const src = window.RF_SOURCE;
  const $ = s => document.querySelector(s);
  const main = $("#main");
  let ROOT, CUT;

  // ----------------------------------------------------------------- utils
  const esc = s => String(s == null ? "" : s).replace(/[&<>"']/g, c => ({"&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"}[c]));
  const T = iso => iso ? Date.parse(iso) / 1000 : null;
  const dur = msv => {
    if (msv == null) return "—";
    const s = msv / 1000;
    if (s < 10) return s.toFixed(1) + "s";
    if (s < 59.5) return Math.round(s) + "s";
    if (s < 3570) { const r = Math.round(s); return Math.floor(r / 60) + "m " + String(r % 60).padStart(2, "0") + "s"; }
    const m = Math.round(s / 60); return Math.floor(m / 60) + "h " + String(m % 60).padStart(2, "0") + "m";
  };
  const ago = iso => {
    if (!iso) return "—";
    const s = CUT - T(iso);
    if (s < 0) return "in " + dur(-s * 1000).replace(/ \d+s$/, "");
    if (s < 60) return "<1m ago";
    if (s < 3600) return Math.floor(s / 60) + "m ago";
    if (s < 86400) return Math.floor(s / 3600) + "h " + Math.floor((s % 3600) / 60) + "m ago";
    return Math.floor(s / 86400) + "d " + Math.floor((s % 86400) / 3600) + "h ago";
  };
  const clock = iso => iso ? new Date(iso).toISOString().slice(11, 16) : "—";
  const dateTime = iso => iso ? new Date(iso).toUTCString().slice(5, 22).replace(/ (\d\d:)/, " · $1") : "—";
  const pct = (a, b) => { if (!b) return "—"; const v = 100 * a / b; return (v > 0 && v < 1 || v > 99 && v < 100 ? v.toFixed(1) : Math.round(v)) + "%"; };
  const route = h => "#/" + h;
  const assetName = id => { const i = id.lastIndexOf("."); return `<span class="ns">${esc(id.slice(0, i + 1))}</span>${esc(id.slice(i + 1))}`; };
  const gap = (text) => ` data-gap="${esc(text)}"`;
  const GAP = {
    time: "record: attempt ready/claim/start/finish times",
    host: "record: worker host, capacity, heartbeats",
    res: "record: per-attempt CPU/memory",
    err: "record: failure class/message",
    run: "export: run record + status rollup",
    worker: "export: worker per attempt",
    meta: "record: materialization metadata",
    schema: "export: schema observations",
    auto: "export: trigger evaluations",
    place: "export: placement explanation",
    checks: "export: check results per partition"
  };

  const ICON = {succeeded: "ok", materialized: "ok", passed: "ok", admitting: "ok", completed_empty: "empty", failed: "fail", upstream_failed: "fail",
    running: "run", queued: "queued", blocked: "queued", missing: "queued", skipped: "skip", draining: "warn", stale: "warn", warn: "warn", retried: "warn",
    held: "lock", unknown_effects: "unknown", pending: "queued", confirmed: "ok", observed: "info"};
  const LABEL = {succeeded: "Succeeded", failed: "Failed", upstream_failed: "Upstream failed", running: "Running", queued: "Queued", blocked: "Blocked by hold",
    held: "Held", unknown_effects: "Unknown effects", materialized: "Materialized", completed_empty: "Empty (complete)", missing: "Missing",
    passed: "Passed", admitting: "Admitting", draining: "Draining", stale: "Heartbeat stale", warn: "Check warning", skipped: "Skipped",
    pending: "Pending", confirmed: "Consumed", observed: "Observed", retried: "Retried"};
  const CLS = {unknown_effects: "held", completed_empty: "empty", confirmed: "succeeded", pending: "queued", observed: "queued", admitting: "active"};
  const st = (s, label) => `<span class="st st-${CLS[s] || s}"><i class="ico ico-${ICON[s] || "info"}"></i>${esc(label || LABEL[s] || s)}</span>`;

  // tooltips: any element with data-tip ("Title\nline\nline")
  const tip = $("#tip");
  document.addEventListener("mousemove", e => {
    const el = e.target.closest && e.target.closest("[data-tip]");
    if (!el) { tip.hidden = true; return; }
    const lines = el.getAttribute("data-tip").split("\n");
    tip.innerHTML = `<b>${esc(lines[0])}</b>` + lines.slice(1).map(l => `<div class="tk">${esc(l)}</div>`).join("");
    tip.hidden = false;
    const x = Math.min(e.clientX + 14, innerWidth - tip.offsetWidth - 8), y = Math.min(e.clientY + 14, innerHeight - tip.offsetHeight - 8);
    tip.style.left = x + "px"; tip.style.top = y + "px";
  });
  document.addEventListener("click", e => {
    const r = e.target.closest("tr[data-href], [data-href]:not(a)");
    if (r && !e.target.closest("a, button")) location.hash = r.getAttribute("data-href");
  });

  // sparkline from numeric array (nulls skipped)
  function spark(vals, w = 90, h = 22, label = "") {
    const pts = vals.map((v, i) => [i, v]).filter(p => p[1] != null);
    if (pts.length < 2) return `<svg class="spark" width="${w}" height="${h}"></svg>`;
    const max = Math.max(...pts.map(p => p[1])) || 1, n = vals.length - 1 || 1;
    const xy = pts.map(([i, v]) => [(i / n) * (w - 2) + 1, h - 2 - (v / max) * (h - 5)]);
    const d = "M" + xy.map(p => p[0].toFixed(1) + "," + p[1].toFixed(1)).join("L");
    const last = xy[xy.length - 1];
    return `<svg class="spark" width="${w}" height="${h}" role="img" aria-label="${esc(label)}"><path class="ar" d="${d}L${last[0]},${h}L${xy[0][0]},${h}Z"/><path class="ln" d="${d}"/><circle cx="${last[0]}" cy="${last[1]}" r="2" fill="var(--cat-1)"/></svg>`;
  }

  // --------------------------------------------------------- shared data
  let CACHE = null;
  async function load() {
    if (CACHE) return CACHE;
    const [assets, tasks, workers, holds, autos, daily, hourly, runDaily] = await Promise.all([
      src.all("assets"), src.all("tasks"), src.all("workers"), src.all("recovery_holds"), src.all("automations"),
      src.rollup("task_daily"), src.rollup("worker_hourly"), src.rollup("run_daily")]);
    const runsPage = await src.all("runs", 400);
    const workerById = Object.fromEntries(workers.map(w => [w.id, w]));
    const workerByName = Object.fromEntries(workers.map(w => [w.logical_id, w]));
    const days = []; for (let d = 13; d >= 0; d--) days.push(new Date((CUT - d * 86400) * 1000).toISOString().slice(0, 10));
    const taskSeries = (task, field) => days.map(d => { const r = daily.find(x => x.task.id === task && x.day === d); return r ? r[field] : null; });
    CACHE = {assets, tasks, workers, holds, autos, daily, hourly, runDaily, runs: runsPage, workerById, workerByName, days, taskSeries,
      taskById: Object.fromEntries(tasks.map(t => [t.id, t])), assetById: Object.fromEntries(assets.map(a => [a.id, a]))};
    return CACHE;
  }
  const partCache = {};
  const partitions = id => partCache[id] || (partCache[id] = src.relatedAll("asset", id, "partitions"));
  async function assetHealth(a) {
    if (a.kind === "observed_dataset") return {state: "observed", label: "Observed"};
    const {holds} = await load();
    if (holds.some(h => h.state === "open" && h.scope.asset.id === a.id)) return {state: "held", label: "Recovery hold"};
    const ps = await partitions(a.id);
    if (ps.some(p => p.state === "failed")) return {state: "failed", label: ps.filter(p => p.state === "failed").length + " failed"};
    if (ps.some(p => p.state === "running")) return {state: "running", label: "Materializing"};
    const cr = await src.relatedAll("asset", a.id, "check_results");
    const latestFail = cr.slice(0, 6).find(c => c.outcome === "failed");
    if (latestFail) return {state: "warn", label: "Check warning"};
    if (ps.some(p => p.state === "queued")) return {state: "queued", label: "Queued"};
    return {state: "succeeded", label: "Healthy"};
  }

  function head(crumbs, title, sub, actions) {
    return `<div class="crumbs">${crumbs.map(([t, h]) => h ? `<a href="${h}">${esc(t)}</a><span>/</span>` : `<span>${esc(t)}</span>`).join("")}</div>
      <div class="page-head"><div><h1>${title}</h1>${sub ? `<p class="sub">${sub}</p>` : ""}</div>${actions ? `<div class="actions">${actions}</div>` : ""}</div>`;
  }
  const cli = cmd => `<button class="btn" type="button" data-copy="${esc(cmd)}" data-tip="Copy CLI\n${esc(cmd)}\nA static export cannot act; run this on an authorized host.">⧉ ${esc(cmd.split(" ").slice(0, 3).join(" "))} …</button>`;
  document.addEventListener("click", e => {
    const b = e.target.closest("[data-copy]");
    if (b) { navigator.clipboard && navigator.clipboard.writeText(b.getAttribute("data-copy")); b.blur(); }
  });

  // ============================================================= OVERVIEW
  async function viewHome() {
    const D = await load();
    const runs = D.runs;
    const last24 = runs.filter(r => CUT - T(r.created_at) < 86400);
    const failed24 = last24.filter(r => r.status === "failed").length;
    const attempts = await src.all("attempts");
    const queued = attempts.filter(a => a.status === "queued");
    const waits = attempts.filter(a => a.queue_wait_ms != null && CUT - T(a.ready_at) < 86400).map(a => a.queue_wait_ms).sort((a, b) => a - b);
    const p95 = waits[Math.floor(waits.length * .95)];
    const openHolds = D.holds.filter(h => h.state === "open");

    // 14-day figures come from the derived run_daily rollup, not from paging runs
    const day = d => D.runDaily.filter(x => x.day === d);
    const sum = (xs, f) => xs.reduce((s, x) => s + f(x), 0);
    const perDay = D.days.map(d => sum(day(d), x => x.runs));
    const okOf = xs => sum(xs, x => x.by_status.succeeded || 0), finOf = xs => sum(xs, x => x.finished);
    const okRate = D.days.map(d => finOf(day(d)) ? okOf(day(d)) / finOf(day(d)) * 100 : null);

    let html = head([["acme-data / prod"]], "Overview", `Everything below is as of the export cut <b>${dateTime(ROOT.cut.at)} UTC</b>. Republish the export to see newer state.`);
    html += `<div class="grid g-4">
      <div class="card stat"><div class="label">Runs · last 24h</div><div class="value">${last24.length}<small>${failed24} failed</small></div>${spark(perDay, 220, 26, "runs per day")}<div class="foot">14-day trend, runs per day</div></div>
      <div class="card stat"><div class="label">Run success · 14d</div><div class="value">${pct(okOf(D.runDaily), finOf(D.runDaily))}</div>${spark(okRate, 220, 26, "success rate")}<div class="foot">Finished runs that succeeded, per day</div></div>
      <div class="card stat"${gap(GAP.time)}><div class="label">Queue wait p95 · 24h</div><div class="value">${dur(p95)}<small>${queued.length} waiting now</small></div>${spark(D.days.map(d => { const xs = D.daily.filter(r => r.day === d).map(r => r.queue_wait_p95_ms).filter(x => x != null); return xs.length ? Math.max(...xs) : null; }), 220, 26, "queue wait")}<div class="foot">Ready → claimed, all tasks</div></div>
      <div class="card stat"><div class="label">Open recovery holds</div><div class="value" style="color:var(--held)">${openHolds.length}<small>blocking ${attempts.filter(a => a.status === "blocked").length} loads</small></div><div class="foot" style="margin-top:14px"><a class="link" href="#/recovery">Review holds →</a></div></div>
    </div>`;

    // state timeline by job, last 24h
    const jobs = [...new Set(runs.map(r => r.job))];
    const from = CUT - 86400, W = 1000;
    const x = t => ((t - from) / 86400) * W;
    let rows = "";
    for (const j of jobs) {
      const rs = runs.filter(r => r.job === j && T(r.created_at) + (r.duration_ms || 0) / 1000 > from);
      rows += `<div class="row"><div class="lab"><span class="t">${esc(j)}</span></div><div class="track">${rs.map(r => {
        const s = Math.max(T(r.started_at), from), e = r.finished_at ? T(r.finished_at) : CUT;
        const l = x(s) / W * 100, w = Math.max(0.35, (x(e) - x(s)) / W * 100);
        return `<a class="seg" href="#/runs/${esc(r.id)}" style="left:${l}%;width:${w}%;background:var(--${{succeeded: "ok", failed: "fail", running: "run", held: "held", blocked: "queued", queued: "queued"}[r.status]})" data-tip="${esc(r.id)}\n${esc(LABEL[r.status])} · ${dur(r.duration_ms)}\nstarted ${clock(r.started_at)} UTC"></a>`;
      }).join("")}</div></div>`;
    }
    let ticks = ""; for (let h = 0; h <= 24; h += 3) ticks += `<span style="left:${h / 24 * 100}%">${new Date((from + h * 3600) * 1000).toISOString().slice(11, 16)}</span>`;
    html += `<div class="grid g-main" style="margin-top:16px">
      <section class="card" style="align-self:start"><header><h2>Runs by job · last 24 hours</h2><div class="aside"><span class="legend"><span><i style="background:var(--ok)"></i>Succeeded</span><span><i style="background:var(--fail)"></i>Failed</span><span><i style="background:var(--run)"></i>Running</span><span><i style="background:var(--held)"></i>Held</span><span><i style="background:var(--queued)"></i>Blocked</span></span></div></header>
      <div class="body flush swim wide">${rows}<div class="row"><div class="lab faint">UTC</div><div class="track" style="height:22px"><div class="gantt"><div class="axis" style="display:block;border:0"><div class="ticks">${ticks}</div></div></div></div></div></div></section>
      <section class="card"><header><h2>Needs attention</h2><div class="aside">${5} items</div></header><ul class="attn">
        ${openHolds.map(h => `<li><i class="ico ico-lock" style="color:var(--held)"></i><div><a class="t link" href="#/recovery">Recovery hold on ${esc(h.scope.asset.id)}</a><div class="d">${esc(h.reason)} ${h.pending_inputs.length === 1 ? "1 selected batch waits" : h.pending_inputs.length + " selected batches wait"}. Opened ${ago(h.opened_at)}.</div></div></li>`).join("")}
        ${queued.map(a => `<li${gap(GAP.place)}><i class="ico ico-queued" style="color:var(--warn)"></i><div><a class="t link" href="#/runs/${esc(a.run.id)}">${esc(a.task.id)} waiting for capacity</a><div class="d">${esc(a.placement ? a.placement.summary : "")}</div></div></li>`).join("")}
        <li><i class="ico ico-fail" style="color:var(--fail)"></i><div><a class="t link" href="#/assets/analytics.revenue_by_region/partitions">revenue_by_region · 1 partition being repaired</a><div class="d">The EMEA rollup failed twice (missing EUR rate). A backfill started 22m ago is re-running it; it was running at the cut.</div></div></li>
        <li><i class="ico ico-warn" style="color:var(--warn)"></i><div><a class="t link" href="#/workers/${esc(D.workerByName["gpu-01"].id)}">gpu-01 heartbeat stale</a><div class="d" ${gap(GAP.host)}>Last heartbeat 41m before the cut. Sole eligible worker for group ml.</div></div></li>
        <li><i class="ico ico-warn" style="color:var(--warn)"></i><div><a class="t link" href="#/assets/analytics.sales_daily/checks">sales_daily freshness check warned</a><div class="d">1 of 42 recent check results failed (severity warn).</div></div></li>
      </ul></section></div>`;

    // assets + workers
    const healths = await Promise.all(D.assets.map(assetHealth));
    html += `<div class="grid g-2" style="margin-top:16px">
      <section class="card"><header><h2>Assets</h2><div class="aside"><a class="link" href="#/catalog">Open catalog →</a></div></header><div class="body flush"><table><thead><tr><th>Asset</th><th>Health</th><th>Last materialized</th></tr></thead><tbody>
      ${(await Promise.all(D.assets.map(async (a, i) => {
        const lm = a.latest_materialization ? await src.get("materialization", a.latest_materialization.id) : null;
        return `<tr data-href="#/assets/${esc(a.id)}"><td class="asset-key">${assetName(a.id)}</td><td>${st(healths[i].state, healths[i].label)}</td><td class="num muted">${lm ? ago(lm.accepted_at) : "—"}</td></tr>`;
      }))).join("")}</tbody></table></div></section>
      <section class="card"><header><h2>Workers</h2><div class="aside"><a class="link" href="#/cluster">Open cluster →</a></div></header><div class="body flush"><table><thead><tr><th>Worker</th><th>State</th><th class="r">Slots</th><th>Attempts · 24h</th><th class="r">Busy</th></tr></thead><tbody>
      ${(() => { const n = w => attempts.filter(a => a.worker && a.worker.id === w.id && CUT - T(a.started_at) < 86400).length; const mx = Math.max(...D.workers.map(n), 1);
        return D.workers.map(w => `<tr data-href="#/workers/${esc(w.id)}"><td class="mono">${esc(w.logical_id)}</td><td>${st(workerState(w))}</td><td class="r num"${gap(GAP.host)}>${w.capacity.slots}</td><td${gap(GAP.worker)}><div style="display:flex;gap:8px;align-items:center"><div style="flex:1;height:6px;background:var(--surface-3);border-radius:3px"><div style="width:${n(w) / mx * 100}%;height:6px;border-radius:3px;background:var(--seq-3)"></div></div><span class="num muted" style="width:30px;text-align:right">${n(w)}</span></div></td><td class="r num"${gap(GAP.time)}>${busyShare(D, w, 24)}%</td></tr>`).join(""); })()}
      </tbody></table></div></section></div>`;
    main.innerHTML = html;
  }
  const workerState = w => w.admission === "draining" ? "draining" : (CUT - T(w.last_heartbeat_at) > 300 ? "stale" : "admitting");
  function busyShare(D, w, hours) {
    const from = CUT - hours * 3600;
    const ms = D.hourly.filter(r => r.worker.id === w.id && T(r.hour) >= from).reduce((s, r) => s + r.busy_slot_ms, 0);
    const v = ms / (hours * 3600 * 1000 * w.capacity.slots) * 100;
    return v < 10 ? +v.toFixed(1) : Math.round(v);
  }

  // ============================================================== CATALOG
  async function viewCatalog(params) {
    const D = await load();
    const q = (params.get("q") || "").toLowerCase();
    const f = {kind: params.getAll("kind"), group: params.getAll("group"), owner: params.getAll("owner"), health: params.getAll("health")};
    const rows = await Promise.all(D.assets.map(async a => {
      const h = await assetHealth(a);
      const ps = await partitions(a.id);
      const lm = a.latest_materialization ? await src.get("materialization", a.latest_materialization.id) : null;
      const cr = await src.relatedAll("asset", a.id, "check_results");
      return {a, h, ps, lm, cr};
    }));
    const facet = (name, label, values) => `<h4>${label}</h4>${values.map(([v, n, txt]) => `<label><input type="checkbox" data-facet="${name}" value="${esc(v)}" ${f[name].includes(v) ? "checked" : ""}> ${txt || esc(v)} <span class="c">${n}</span></label>`).join("")}`;
    const count = (fn, v) => rows.filter(r => fn(r) === v).length;
    const uniq = fn => [...new Set(rows.map(fn))];
    const match = r => (!q || (r.a.id + " " + r.a.description + " " + r.a.tags.join(" ")).toLowerCase().includes(q))
      && (!f.kind.length || f.kind.includes(r.a.kind)) && (!f.group.length || f.group.includes(r.a.group))
      && (!f.owner.length || f.owner.includes(r.a.owners[0])) && (!f.health.length || f.health.includes(r.h.state));
    const shown = rows.filter(match);
    let html = head([["Catalog"]], "Asset catalog", `${D.assets.length} assets and observed datasets in this export. Search and filters run in your browser over the export's index files.`);
    html += `<div class="catalog"><aside class="facets card body" style="align-self:start">
      ${facet("kind", "Kind", uniq(r => r.a.kind).map(v => [v, count(r => r.a.kind, v), v === "asset" ? "Asset" : "Observed dataset"]))}
      ${facet("health", "Health", uniq(r => r.h.state).map(v => [v, count(r => r.h.state, v), st(v, {succeeded: "Healthy", failed: "Failed", held: "Recovery hold", warn: "Check warning", running: "Materializing", observed: "Observed", queued: "Queued"}[v])]))}
      ${facet("group", "Group", uniq(r => r.a.group).map(v => [v, count(r => r.a.group, v)]))}
      ${facet("owner", "Owner", uniq(r => r.a.owners[0]).map(v => [v, count(r => r.a.owners[0], v)]))}
    </aside><div>
      <div class="filterbar"><input type="search" id="cat-q" placeholder="Filter by key, description or tag" value="${esc(q)}" aria-label="Filter assets"><span class="muted">${shown.length} of ${rows.length}</span><a class="btn" href="#/lineage">View as graph</a></div>
      <section class="card"><div class="body flush table-wrap"><table><thead><tr><th>Asset</th><th>Health · checks</th><th>Partitions (latest 14)</th><th>Last materialized</th><th>Producer</th><th class="r">p50 · 14d</th></tr></thead><tbody>
      ${shown.map(({a, h, ps, lm, cr}) => {
        const last = ps.slice(-14);
        const failing = new Set(cr.filter(c => c.outcome === "failed").map(c => c.check));
        const task = a.producer && a.producer.id;
        return `<tr data-href="#/assets/${esc(a.id)}"><td><div class="asset-key">${assetName(a.id)}</div><div class="faint" style="font-size:12px;max-width:32ch;white-space:nowrap;overflow:hidden;text-overflow:ellipsis">${esc(a.description)}</div></td>
          <td>${st(h.state, h.label)}<div class="faint" style="font-size:11.5px;margin-top:3px">${a.checks.length ? `checks ${a.checks.length - failing.size}/${a.checks.length} passing${failing.size ? ` · <span style="color:var(--warn)">${failing.size} warned</span>` : ""}` : "no checks"}</div></td>
          <td style="min-width:130px">${a.partitioning ? `<div class="pstrip">${last.map(p => `<i class="p-${p.state === "completed_empty" ? "empty" : p.state === "queued" ? "missing" : p.state}" data-tip="${esc(p.key)}\n${esc(LABEL[p.state] || p.state)}${p.consumption ? "\nconsumption: " + p.consumption : ""}"></i>`).join("")}</div><div class="faint" style="font-size:11.5px;margin-top:2px">${ps.filter(p => p.state === "materialized").length}/${ps.length} ${esc(a.partitioning.kind)}</div>` : `<span class="faint">${a.kind === "observed_dataset" ? "external" : "unpartitioned"}</span>`}</td>
          <td class="num">${lm ? `${ago(lm.accepted_at)}<div class="faint" style="font-size:11.5px">${esc(lm.partition || "whole asset")}</div>` : "<span class='faint'>—</span>"}</td>
          <td>${task ? `<a class="link mono" href="#/tasks/${esc(task)}">${esc(task)}</a>` : `<span class="faint">${esc(a.lineage_source.replace("_", " "))}</span>`}</td>
          <td class="r"${gap(GAP.time)}>${task ? spark(D.taskSeries(task, "duration_p50_ms"), 72, 22, "p50 duration") : ""}</td></tr>`;
      }).join("") || `<tr><td colspan="6" class="empty-note">No assets match. Clear a filter or the search text.</td></tr>`}
      </tbody></table></div></section></div></div>`;
    main.innerHTML = html;
    const sync = () => {
      const p = new URLSearchParams();
      const v = $("#cat-q").value.trim(); if (v) p.set("q", v);
      document.querySelectorAll("[data-facet]:checked").forEach(c => p.append(c.dataset.facet, c.value));
      history.replaceState(null, "", "#/catalog" + (p.toString() ? "?" + p : ""));
      render(true);
    };
    let tmr; $("#cat-q").addEventListener("input", () => { clearTimeout(tmr); tmr = setTimeout(sync, 150); });
    document.querySelectorAll("[data-facet]").forEach(c => c.addEventListener("change", sync));
  }

  // ========================================================= ASSET DETAIL
  async function viewAsset(id, tab) {
    const D = await load();
    const a = await src.get("asset", id);
    tab = tab || "overview";
    const [ps, mats, cr, sch] = await Promise.all([partitions(id), src.relatedAll("asset", id, "materializations"), src.relatedAll("asset", id, "check_results"), src.relatedAll("asset", id, "schema_history")]);
    const h = await assetHealth(a);
    const lm = mats.find(m => m.type === "materialization");
    const tabs = [["overview", "Overview"], ["partitions", "Partitions", ps.length], ["history", "History", mats.length], ["checks", "Checks", cr.length], ["schema", "Schema", sch.length]];
    let html = head([["Catalog", "#/catalog"], [a.group]], `<span class="asset-key">${assetName(a.id)}</span> ${st(h.state, h.label)}`,
      esc(a.description), `<a class="btn" href="#/lineage?focus=asset:${esc(a.id)}">Lineage</a>${cli(`rflow materialize --assets ${a.id}`)}`);
    html += `<nav class="tabs">${tabs.map(([k, l, n]) => `<a href="#/assets/${esc(id)}/${k}" ${k === tab ? 'aria-current="page"' : ""}>${l}${n != null ? `<span class="n">${n}</span>` : ""}</a>`).join("")}<a href="#/lineage?focus=asset:${esc(a.id)}">Lineage ↗</a></nav>`;

    if (tab === "overview") {
      const att = lm ? await src.get("attempt", lm.attempt.id) : null;
      html += `<div class="grid g-main"><div class="grid">`;
      if (a.partitioning) html += `<section class="card"><header><h2>Partition coverage</h2><div class="aside"><a class="link" href="#/assets/${esc(id)}/partitions">All partitions →</a></div></header><div class="body">${partitionView(a, ps, true)}</div></section>`;
      // producer durations per materialization
      if (a.producer) {
        const tA = (await src.relatedAll("task", a.producer.id, "attempts")).filter(x => x.duration_ms != null).slice(0, 60).reverse();
        html += `<section class="card"><header><h2>${esc(a.producer.id)} · attempt duration</h2><div class="aside">last ${tA.length} attempts</div></header><div class="body"${gap(GAP.time)}>${barChart(tA)}</div></section>`;
      }
      html += `<section class="card"><header><h2>Latest materializations</h2></header><div class="body flush">${matTable(mats.slice(0, 6), D)}</div></section></div>`;
      html += `<div class="grid" style="align-content:start"><section class="card"><header><h2>About</h2></header><div class="body"><dl class="kv">
        <dt>Kind</dt><dd>${a.kind === "asset" ? "Asset" : "Observed dataset"} <span class="faint">(${esc(a.lineage_source.replace(/_/g, " "))})</span></dd>
        <dt>Owners</dt><dd>${a.owners.map(esc).join(", ")}</dd><dt>Group</dt><dd>${esc(a.group)}</dd>
        <dt>Partitioning</dt><dd>${a.partitioning ? esc(a.partitioning.label) : "None"}</dd>
        <dt>Produced by</dt><dd>${a.producer ? `<a class="link mono" href="#/tasks/${esc(a.producer.id)}">${esc(a.producer.id)}</a>` : "—"}</dd>
        <dt>Consumed by</dt><dd>${a.consumers.map(c => `<a class="link mono" href="#/tasks/${esc(c.id)}">${esc(c.id)}</a>`).join(", ") || "—"}</dd>
        <dt>Tags</dt><dd>${a.tags.map(t => `<span class="tag">${esc(t)}</span>`).join("")}</dd></dl></div></section>`;
      if (lm) html += `<section class="card"><header><h2>Latest version</h2><div class="aside">${ago(lm.accepted_at)}</div></header><div class="body"><dl class="kv">
        <dt>Version</dt><dd class="mono">${esc(lm.version)}</dd><dt>Partition</dt><dd>${esc(lm.partition || "whole asset")}</dd>
        <dt>Data changed</dt><dd>${lm.data_changed ? "Yes" : "No (same logical version)"}</dd>
        <dt>Run</dt><dd><a class="link mono" href="#/runs/${esc(lm.run.id)}">${esc(lm.run.id)}</a></dd>
        <dt>Attempt</dt><dd class="mono">${esc(lm.attempt.id)}${att && att.number > 1 ? " · retry " + (att.number - 1) : ""}</dd>
        <dt>Worker</dt><dd${gap(GAP.worker)}>${att && att.worker ? `<a class="link mono" href="#/workers/${esc(att.worker.id)}">${esc(att.worker.logical_id)}</a>` : "—"}</dd>
        <dt>Duration</dt><dd${gap(GAP.time)}>${att ? dur(att.duration_ms) : "—"}</dd>
        <dt>Rows</dt><dd${gap(GAP.meta)}>${lm.metadata.rows != null ? lm.metadata.rows.toLocaleString() : lm.metadata.merged_batches ? lm.metadata.merged_batches + " batches merged" : "not reported"}</dd></dl></div></section>`;
      if (a.checks.length) html += `<section class="card"><header><h2>Checks</h2></header><div class="body">${checkSummary(a, cr)}</div></section>`;
      html += `</div></div>`;
    } else if (tab === "partitions") {
      html += a.partitioning ? `<section class="card"><header><h2>${esc(a.partitioning.label)} partitions</h2><div class="aside">${ps.length} known in this export</div></header><div class="body">${partitionView(a, ps, false)}</div></section><div id="pdetail" style="margin-top:16px"></div>` : `<div class="card empty-note">This asset is not partitioned. Each materialization replaces the whole asset; see History.</div>`;
    } else if (tab === "history") {
      html += `<section class="card"><header><h2>Materializations and coverage</h2><div class="aside">Newest first</div></header><div class="body flush table-wrap">${matTable(mats, D)}</div></section>`;
    } else if (tab === "checks") {
      html += a.checks.length ? `<section class="card"><header><h2>Check results</h2></header><div class="body">${checkSummary(a, cr)}</div><div class="body flush table-wrap"><table><thead><tr><th>Evaluated</th><th>Check</th><th>Partition</th><th>Outcome</th><th>Severity</th><th>Detail</th></tr></thead><tbody>
        ${cr.map(c => `<tr><td class="num muted">${dateTime(c.evaluated_at)}</td><td class="mono">${esc(c.check)}</td><td>${esc(c.partition || "—")}</td><td>${st(c.outcome === "passed" ? "passed" : c.severity === "warn" ? "warn" : "failed", c.outcome === "passed" ? "Passed" : "Failed")}</td><td>${esc(c.severity)}</td><td class="muted">${esc(c.detail || c.value || "")}</td></tr>`).join("")}</tbody></table></div></section>`
        : `<div class="card empty-note">No checks are declared for this asset. A check is distinct from task success and materialization.</div>`;
    } else if (tab === "schema") {
      html += sch.length ? `<div class="grid g-2">${sch.slice().reverse().map((s, i) => `<section class="card"${gap(GAP.schema)}><header><h2>${i === 0 ? "Current schema" : "Earlier schema"}</h2><div class="aside">observed ${dateTime(s.observed_at)}${s.change ? " · " + esc(s.change) : ""}</div></header><div class="body flush"><table><thead><tr><th>Field</th><th>Type</th></tr></thead><tbody>${s.fields.map(f => `<tr><td class="mono">${esc(f.name)}${s.change && s.change.includes(f.name) ? ' <span class="st st-running">new</span>' : ""}</td><td class="mono muted">${esc(f.type)}</td></tr>`).join("")}</tbody></table></div></section>`).join("")}</div>`
        : `<div class="card empty-note">No schema evidence is retained for this asset in this export. RustFlow does not infer schemas.</div>`;
    }
    main.innerHTML = html;
    main.querySelectorAll(".pmatrix .cell").forEach(c => c.addEventListener("click", () => partitionDetail(a, ps.find(p => p.key === c.dataset.key))));
  }
  async function partitionDetail(a, p) {
    const el = $("#pdetail"); if (!el || !p) { if (p) location.hash = `#/assets/${a.id}/partitions`; return; }
    const m = p.latest && p.latest.type === "materialization" ? await src.get("materialization", p.latest.id) : null;
    const att = p.attempt ? await src.get("attempt", p.attempt.id) : m ? await src.get("attempt", m.attempt.id) : null;
    el.innerHTML = `<section class="card"><header><h2>Partition ${esc(p.key)}</h2>${st(p.state)}${p.consumption ? st(p.consumption === "held" ? "held" : p.consumption, "Consumption: " + p.consumption) : ""}</header><div class="body"><dl class="kv">
      ${m ? `<dt>Version</dt><dd class="mono">${esc(m.version)}</dd><dt>Accepted</dt><dd>${dateTime(m.accepted_at)} UTC</dd><dt>Run</dt><dd><a class="link mono" href="#/runs/${esc(m.run.id)}">${esc(m.run.id)}</a></dd>` : ""}
      ${p.state === "completed_empty" ? `<dt>Meaning</dt><dd>The producing task succeeded and reported no new data for this partition. No materialization was written. This is complete, not missing.</dd>` : ""}
      ${att ? `<dt>Attempt</dt><dd class="mono">${esc(att.id)} (#${att.number})</dd><dt>Worker</dt><dd>${att.worker ? esc(att.worker.logical_id) : "not placed"}</dd><dt>Duration</dt><dd>${dur(att.duration_ms)}</dd>${att.error ? `<dt>Error</dt><dd class="code">${esc(att.error.message)}</dd>` : ""}` : ""}
      </dl><div class="pill-row" style="margin-top:12px">${cli(`rflow materialize --assets ${a.id} --partitions ${p.key}`)}</div></div></section>`;
  }
  function partitionView(a, ps, compact) {
    const cls = s => "p-" + ({completed_empty: "empty", queued: "missing"}[s] || s);
    const legend = `<div class="legend" style="margin-top:12px"><span><i class="p-materialized"></i>${a.id.startsWith("landing.") && a.id === "landing.orders_batches" ? "Accepted, not yet consumed" : "Materialized"}</span><span><i class="p-empty"></i>Empty (completed)</span><span><i class="p-failed"></i>Failed</span><span><i class="p-running"></i>Running</span><span><i class="p-missing"></i>Missing / queued</span>${a.id === "landing.orders_batches" ? '<span><i class="p-consumed"></i>Consumed by load</span><span><i class="p-held"></i>Held by recovery</span>' : ""}</div>`;
    const tipOf = p => `${p.key}\n${LABEL[p.state] || p.state}${p.accepted_at ? "\naccepted " + dateTime(p.accepted_at) : ""}${p.consumption ? "\nconsumption: " + p.consumption : ""}`;
    if (a.partitioning.kind === "daily×region") {
      const days = [...new Set(ps.map(p => p.key.split("|")[0]))];
      const regs = a.partitioning.dimensions[1].values;
      let g = `<div class="pmatrix" style="grid-template-columns:70px repeat(${days.length}, minmax(14px,1fr))"><div></div>${days.map(d => `<div class="colh">${d.slice(8)}</div>`).join("")}`;
      for (const r of regs) { g += `<div class="rowh">${r}</div>`; for (const d of days) { const p = ps.find(x => x.key === d + "|" + r) || {key: d + "|" + r, state: "missing"}; g += `<div class="cell ${cls(p.state)}" data-key="${esc(p.key)}" data-tip="${esc(tipOf(p))}" tabindex="0" role="button" aria-label="${esc(p.key + " " + p.state)}"></div>`; } }
      return g + `</div><div class="faint" style="font-size:11.5px;margin-top:4px">Days of December 2026 (UTC) × region</div>` + legend;
    }
    if (a.partitioning.kind === "sparse") {
      const shown = ps.slice(compact ? -96 : -288);
      const color = p => p.state === "materialized" ? (p.consumption === "confirmed" ? "p-consumed" : p.consumption === "held" ? "p-held" : "p-materialized") : cls(p.state);
      return `<div class="pmatrix" style="grid-template-columns:repeat(24, minmax(10px,1fr))">${shown.map(p => `<div class="cell ${color(p)}" style="height:16px" data-key="${esc(p.key)}" data-tip="${esc(tipOf(p))}" tabindex="0" role="button" aria-label="${esc(p.key)}"></div>`).join("")}</div>
        <div class="faint" style="font-size:11.5px;margin-top:6px">One cell per accepted batch, oldest first (latest ${shown.length} of ${ps.length}; older pages load on demand). Empty polls are complete, not missing; a batch stays pending until a load confirms consuming it.</div>` + legend;
    }
    return `<div class="pmatrix" style="grid-template-columns:repeat(${Math.min(ps.length, 14)}, minmax(18px,1fr))">${ps.map(p => `<div class="cell ${cls(p.state)}" data-key="${esc(p.key)}" data-tip="${esc(tipOf(p))}" tabindex="0" role="button"></div>`).join("")}</div>
      <div class="pmatrix" style="grid-template-columns:repeat(${Math.min(ps.length, 14)}, minmax(18px,1fr));margin-top:4px">${ps.map(p => `<div class="colh">${esc(p.key.length > 8 ? p.key.slice(-5) : p.key)}</div>`).join("")}</div>` + legend;
  }
  function barChart(atts) {
    if (!atts.length) return `<div class="empty-note">No timed attempts.</div>`;
    const W = 640, H = 120, max = Math.max(...atts.map(a => a.duration_ms));
    const bw = W / atts.length;
    const nice = Math.ceil(max / 60000) * 60000;
    let g = "";
    for (let i = 0; i <= 2; i++) { const y = H - (i / 2) * (H - 10); g += `<line class="gridl" x1="48" x2="${W}" y1="${y}" y2="${y}"/><text class="axis-t" x="44" y="${y + 3}" text-anchor="end">${dur(nice * i / 2).replace(/ 00s$/, "")}</text>`; }
    return `<svg viewBox="0 0 ${W} ${H + 16}" width="100%" class="bars" role="img" aria-label="Attempt durations">${g}${atts.map((a, i) => {
      const h = Math.max(2, a.duration_ms / nice * (H - 10));
      return `<a href="#/runs/${esc(a.run.id)}"><rect class="b ${a.status === "failed" ? "fail" : ""}" x="${48 + (i + .5) * (W - 48) / atts.length - Math.min(12, (W - 48) / atts.length - 2) / 2}" y="${H - h}" width="${Math.max(2, Math.min(12, (W - 48) / atts.length - 2))}" height="${h}" rx="2" data-tip="${esc(a.id)} · ${esc(LABEL[a.status] || a.status)}\n${dur(a.duration_ms)} on ${esc(a.worker ? a.worker.logical_id : "—")}\n${dateTime(a.started_at)} UTC"/></a>`;
    }).join("")}<text class="axis-t" x="48" y="${H + 13}">${dateTime(atts[0].started_at)}</text><text class="axis-t" x="${W}" y="${H + 13}" text-anchor="end">${dateTime(atts[atts.length - 1].started_at)}</text></svg>`;
  }
  function matTable(mats) {
    return `<table><thead><tr><th>Accepted</th><th>Partition</th><th>Outcome</th><th>Version</th><th>Run</th><th>Task</th><th class="r">Rows</th></tr></thead><tbody>
      ${mats.map(m => `<tr><td class="num muted">${dateTime(m.accepted_at)}</td><td>${esc(m.partition || "whole asset")}</td><td>${m.type === "coverage" ? st("completed_empty") : m.data_changed ? st("materialized") : st("materialized", "Same version")}</td><td class="mono">${esc(m.version || "—")}</td><td><a class="link mono" href="#/runs/${esc(m.run.id)}">${esc(m.run.id)}</a></td><td class="mono">${esc(m.task.id)}</td><td class="r num"${gap(GAP.meta)}>${m.metadata && m.metadata.rows != null ? m.metadata.rows.toLocaleString() : "—"}</td></tr>`).join("")}</tbody></table>`;
  }
  function checkSummary(a, cr) {
    return `<ul style="display:grid;gap:10px">${a.checks.map(c => {
      const rs = cr.filter(x => x.check === c).slice(0, 20).reverse();
      const last = rs[rs.length - 1];
      return `<li style="display:flex;gap:10px;align-items:center"><span class="mono" style="flex:1">${esc(c)}</span><div class="pstrip" style="width:120px">${rs.map(r => `<i class="${r.outcome === "passed" ? "p-materialized" : "p-failed"}" data-tip="${esc(r.partition || "")}\n${r.outcome}${r.detail ? "\n" + r.detail : ""}"></i>`).join("")}</div>${last ? st(last.outcome === "passed" ? "passed" : "failed", last.outcome === "passed" ? "Passed" : "Failed") : st("missing", "No results")}</li>`;
    }).join("")}</ul>`;
  }

  // ============================================================== LINEAGE
  let LIN = {zoom: 1, tx: 30, ty: 20};
  async function viewLineage(params) {
    const D = await load();
    const g = await src.lineage();
    const focus = params.get("focus") || "";
    const depth = params.get("depth") || "all";
    const metric = params.get("metric") || "status";
    const layers = (params.get("layers") || "declared,execution,observed").split(",");
    const nid = r => r.type + ":" + r.id;
    const edges = g.edges.filter(e => layers.includes(e.layer));
    let nodes = g.nodes.map(n => nid(n.ref));
    // focus + depth filter (both directions)
    let keep = new Set(nodes);
    if (focus && depth !== "all") {
      keep = new Set([focus]); let frontier = [focus];
      for (let i = 0; i < +depth * 2; i++) {
        const nx = [];
        for (const e of edges) { const f = nid(e.from), t = nid(e.to); if (frontier.includes(f) && !keep.has(t)) { keep.add(t); nx.push(t); } if (frontier.includes(t) && !keep.has(f)) { keep.add(f); nx.push(f); } }
        frontier = nx;
      }
    }
    nodes = nodes.filter(n => keep.has(n));
    const E = edges.filter(e => keep.has(nid(e.from)) && keep.has(nid(e.to)));
    // ---- layered layout (longest path + barycenter ordering), client-side
    const rank = {}; nodes.forEach(n => rank[n] = 0);
    for (let it = 0; it < nodes.length; it++) for (const e of E) { const f = nid(e.from), t = nid(e.to); if (rank[t] < rank[f] + 1) rank[t] = rank[f] + 1; }
    const layers2 = []; nodes.forEach(n => (layers2[rank[n]] = layers2[rank[n]] || []).push(n));
    const order = {}; layers2.forEach(L => L.forEach((n, i) => order[n] = i));
    for (let pass = 0; pass < 6; pass++) for (let r = 1; r < layers2.length; r++) {
      const L = layers2[r];
      const bc = n => { const ps = E.filter(e => nid(e.to) === n).map(e => order[nid(e.from)]); return ps.length ? ps.reduce((a, b) => a + b, 0) / ps.length : order[n]; };
      L.sort((a, b) => bc(a) - bc(b)); L.forEach((n, i) => order[n] = i);
    }
    const NW = 208, NH = 76, GX = 46, GY = 26;
    const pos = {}; const maxRows = Math.max(...layers2.map(L => L.length));
    layers2.forEach((L, r) => L.forEach((n, i) => pos[n] = {x: r * (NW + GX), y: (i + (maxRows - L.length) / 2) * (NH + GY)}));
    const W = layers2.length * (NW + GX), H = maxRows * (NH + GY);

    // ---- metrics per node (from derived rollups + partitions)
    const info = {};
    for (const n of nodes) {
      const [type, id] = [n.slice(0, n.indexOf(":")), n.slice(n.indexOf(":") + 1)];
      if (type === "task") {
        const att = D.daily.filter(r => r.task.id === id);
        const tot = att.reduce((s, r) => s + r.attempts, 0), fail = att.reduce((s, r) => s + r.failed, 0);
        const p50 = D.taskSeries(id, "duration_p50_ms"), qw = D.taskSeries(id, "queue_wait_p50_ms");
        const lastP50 = p50.filter(x => x != null).slice(-1)[0];
        info[n] = {type, id, title: id, ns: D.taskById[id].group, tot, fail, series: metric === "queue" ? qw : p50,
          line: metric === "failure" ? `${pct(fail, tot)} failed · ${tot} attempts` : metric === "queue" ? `queue p50 ${dur(qw.filter(x => x != null).slice(-1)[0])}` : `p50 ${dur(lastP50)} · ${tot} attempts`,
          state: fail && att.slice(-1)[0] && att.slice(-1)[0].failed ? "failed" : "succeeded"};
        const q = (await src.relatedAll("task", id, "attempts")).find(a => a.status === "queued" || a.status === "running" || a.status === "blocked" || a.status === "unknown_effects");
        if (q) info[n].state = q.status;
      } else {
        const a = D.assetById[id]; const h = await assetHealth(a); const ps = await partitions(id);
        const lm = a.latest_materialization ? await src.get("materialization", a.latest_materialization.id) : null;
        info[n] = {type, id, asset: a, title: id.slice(id.indexOf(".") + 1), ns: id.slice(0, id.indexOf(".")), state: h.state, hlabel: h.label, ps: ps.slice(-20),
          line: a.kind === "observed_dataset" ? (a.lineage_source === "openlineage_import" ? "observed · OpenLineage" : "observed · capture reads") : metric === "freshness" || metric === "status" ? `materialized ${lm ? ago(lm.accepted_at) : "never"}` : a.partitioning ? `${ps.filter(p => p.state === "materialized").length}/${ps.length} partitions materialized` : `materialized ${lm ? ago(lm.accepted_at) : "never"}`};
      }
    }
    const color = s => `var(--${{succeeded: "ok", failed: "fail", running: "run", queued: "queued", blocked: "queued", held: "held", unknown_effects: "held", warn: "warn", observed: "queued"}[s] || "queued"})`;
    const nodeSvg = n => {
      const p = pos[n], I = info[n], sel = n === focus;
      const isTask = I.type === "task";
      const obs = I.asset && I.asset.kind === "observed_dataset";
      let inner = `<rect class="box" width="${NW}" height="${NH}" rx="${isTask ? 6 : 14}"/>`;
      inner += `<rect x="0" y="${isTask ? 0 : 10}" width="4" height="${isTask ? NH : NH - 20}" rx="2" fill="${color(I.state)}"/>`;
      inner += `<text class="kindtag" x="14" y="16">${isTask ? "TASK" : obs ? "OBSERVED" : "ASSET"} · ${esc(I.ns).toUpperCase()}</text>`;
      inner += `<text class="title" x="14" y="34">${esc(I.title.length > 24 ? I.title.slice(0, 23) + "…" : I.title)}</text>`;
      inner += `<text class="meta" x="14" y="52">${esc(I.line)}</text>`;
      if (isTask) {
        const vals = I.series, max = Math.max(...vals.filter(v => v != null), 1);
        const pts = vals.map((v, i) => v == null ? null : [14 + i * ((NW - 28) / (vals.length - 1)), NH - 8 - (v / max) * 12]).filter(Boolean);
        if (pts.length > 1) inner += `<path d="M${pts.map(p => p[0].toFixed(1) + "," + p[1].toFixed(1)).join("L")}" fill="none" stroke="var(--cat-1)" stroke-width="1.3"/>`;
        inner += `<text class="meta" x="${NW - 10}" y="16" text-anchor="end" fill="${color(I.state)}">${esc(LABEL[I.state] || I.state)}</text>`;
      } else if (I.ps && I.ps.length && I.asset.partitioning) {
        const w = (NW - 28) / I.ps.length;
        I.ps.forEach((pp, i) => { inner += `<rect x="${14 + i * w}" y="${NH - 15}" width="${Math.max(1, w - 1.5)}" height="7" rx="1" fill="${pp.state === "completed_empty" ? "none" : color(pp.state === "materialized" ? "succeeded" : pp.state)}" ${pp.state === "completed_empty" ? 'stroke="var(--ok)" stroke-width="1"' : ""}/>`; });
      } else {
        inner += `<text class="meta" x="14" y="${NH - 9}" fill="var(--ink-3)">${I.asset && I.asset.partitioning ? "" : obs ? "external dataset" : "unpartitioned"}</text>`;
      }
      if (!isTask) inner += `<text class="meta" x="${NW - 10}" y="16" text-anchor="end" fill="${color(I.state)}">${esc(I.hlabel)}</text>`;
      const g = isTask ? ` data-gap="${GAP.time}"` : "";
      return `<g class="node ${I.type} ${obs ? "observed" : ""} ${sel ? "sel" : ""}" data-node="${esc(n)}" transform="translate(${p.x},${p.y})" tabindex="0" role="button" aria-label="${esc(I.type + " " + I.id + ", " + (LABEL[I.state] || I.state))}"${g}>${inner}</g>`;
    };
    const edgeSvg = e => {
      const a = pos[nid(e.from)], b = pos[nid(e.to)];
      const x1 = a.x + NW, y1 = a.y + NH / 2, x2 = b.x - 6, y2 = b.y + NH / 2, mx = (x1 + x2) / 2;
      return `<path class="edge ${e.layer}" data-from="${esc(nid(e.from))}" data-to="${esc(nid(e.to))}" d="M${x1},${y1} C${mx},${y1} ${mx},${y2} ${x2},${y2}" marker-end="url(#arr)"><title>${esc(e.layer + ": " + e.evidence)}</title></path>`;
    };
    const opts = D.assets.map(a => `<option value="asset:${esc(a.id)}" ${focus === "asset:" + a.id ? "selected" : ""}>${esc(a.id)}</option>`).join("") + D.tasks.map(t => `<option value="task:${esc(t.id)}" ${focus === "task:" + t.id ? "selected" : ""}>task · ${esc(t.id)}</option>`).join("");
    let html = head([["Lineage"]], "Lineage", "Tasks and assets with metrics from this export. Declared edges come from definitions; execution edges from accepted receipts; observed edges from imported events. They are kept apart.");
    html += `<div class="lin-toolbar">
      <label>Focus <select id="lf"><option value="">Whole graph</option>${opts}</select></label>
      <label>Depth <select id="ld">${["1", "2", "all"].map(d => `<option ${d === depth ? "selected" : ""}>${d}</option>`).join("")}</select></label>
      <label>Metric <select id="lm">${[["status", "Status & freshness"], ["duration", "Duration p50"], ["queue", "Queue wait p50"], ["failure", "Failure rate (14d)"]].map(([v, l]) => `<option value="${v}" ${v === metric ? "selected" : ""}>${l}</option>`).join("")}</select></label>
      <span class="seg" role="group" aria-label="Edge layers">${["declared", "execution", "observed"].map(l => `<button type="button" data-layer="${l}" aria-pressed="${layers.includes(l)}">${l[0].toUpperCase() + l.slice(1)}</button>`).join("")}</span>
      <span class="faint" style="margin-left:auto;font-size:12px">${nodes.length} nodes · ${E.length} edges · layout computed in your browser</span></div>`;
    html += `<div class="lineage-wrap"><div class="lineage-canvas" id="lc"><svg id="lsvg" aria-label="Lineage graph"><defs><marker id="arr" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="7" markerHeight="7" orient="auto-start-reverse"><path d="M0,0L10,5L0,10z" fill="var(--ink-3)"/></marker></defs><g id="vp">${E.map(edgeSvg).join("")}${nodes.map(nodeSvg).join("")}</g></svg>
      <div class="lin-legend"><div><svg width="22" height="10"><rect width="20" height="9" rx="2" fill="none" stroke="var(--ink-3)"/></svg>Task</div><div><svg width="22" height="10"><rect width="20" height="9" rx="4.5" fill="none" stroke="var(--ink-3)"/></svg>Asset</div><div><svg width="22" height="10"><rect width="20" height="9" rx="4.5" fill="none" stroke="var(--ink-3)" stroke-dasharray="3 2"/></svg>Observed dataset</div><div><svg width="22" height="10"><path d="M0 5h20" stroke="var(--ink-3)" stroke-dasharray="4 3"/></svg>Observed edge</div></div>
      <svg class="minimap" id="mm" viewBox="-20 -20 ${W + 40} ${H + 40}" aria-hidden="true">${nodes.map(n => `<rect x="${pos[n].x}" y="${pos[n].y}" width="${NW}" height="${NH}" rx="6" fill="${color(info[n].state)}" opacity=".55"/>`).join("")}<rect id="mmv" fill="none" stroke="var(--accent)" stroke-width="${Math.max(4, W / 150)}"/></svg>
      <div class="zoomctl"><button type="button" id="zin" aria-label="Zoom in">+</button><button type="button" id="zout" aria-label="Zoom out">−</button><button type="button" id="zfit" aria-label="Fit">⤢</button></div></div>
      <aside class="inspector" id="insp"></aside></div>`;
    main.innerHTML = html;
    const setParam = (k, v) => { const p = new URLSearchParams(params); if (v) p.set(k, v); else p.delete(k); location.hash = "#/lineage?" + p; };
    $("#lf").onchange = e => setParam("focus", e.target.value);
    $("#ld").onchange = e => setParam("depth", e.target.value);
    $("#lm").onchange = e => setParam("metric", e.target.value);
    main.querySelectorAll("[data-layer]").forEach(b => b.onclick = () => { const s = new Set(layers); s.has(b.dataset.layer) ? s.delete(b.dataset.layer) : s.add(b.dataset.layer); setParam("layers", [...s].join(",")); });
    // pan / zoom
    const vp = $("#vp"), canvas = $("#lc");
    const apply = () => {
      vp.setAttribute("transform", `translate(${LIN.tx},${LIN.ty}) scale(${LIN.zoom})`);
      const r = canvas.getBoundingClientRect();
      const mm = $("#mmv"); mm.setAttribute("x", -LIN.tx / LIN.zoom); mm.setAttribute("y", -LIN.ty / LIN.zoom); mm.setAttribute("width", r.width / LIN.zoom); mm.setAttribute("height", r.height / LIN.zoom);
    };
    // Fit, but never below a readable zoom: large graphs open at the focus
    // (or the sources) and are explored by panning, with the minimap for context.
    const fit = (all) => {
      const r = canvas.getBoundingClientRect();
      const full = Math.min(1.1, (r.width - 60) / W, (r.height - 120) / H);
      LIN.zoom = all ? full : Math.max(0.72, full);
      const anchor = focus && pos[focus] ? pos[focus] : null;
      if (LIN.zoom > full + 1e-6) {
        LIN.tx = anchor ? r.width / 2 - (anchor.x + NW / 2) * LIN.zoom : 30;
        LIN.ty = anchor ? r.height / 2 - (anchor.y + NH / 2) * LIN.zoom : (r.height - H * LIN.zoom) / 2 + 20;
      } else { LIN.tx = (r.width - W * LIN.zoom) / 2; LIN.ty = Math.max(80, (r.height - H * LIN.zoom) / 2); }
      apply();
    };
    fit(false);
    canvas.addEventListener("wheel", e => { e.preventDefault(); const r = canvas.getBoundingClientRect(); const k = e.deltaY < 0 ? 1.12 : 1 / 1.12; const mx = e.clientX - r.left, my = e.clientY - r.top; LIN.tx = mx - (mx - LIN.tx) * k; LIN.ty = my - (my - LIN.ty) * k; LIN.zoom *= k; apply(); }, {passive: false});
    let drag = null;
    canvas.addEventListener("pointerdown", e => { if (e.target.closest(".node, button")) return; drag = [e.clientX - LIN.tx, e.clientY - LIN.ty]; canvas.setPointerCapture(e.pointerId); });
    canvas.addEventListener("pointermove", e => { if (drag) { LIN.tx = e.clientX - drag[0]; LIN.ty = e.clientY - drag[1]; apply(); } });
    canvas.addEventListener("pointerup", () => drag = null);
    $("#zin").onclick = () => { LIN.zoom *= 1.2; apply(); }; $("#zout").onclick = () => { LIN.zoom /= 1.2; apply(); }; $("#zfit").onclick = () => fit(true);
    // selection → highlight lineage path + inspector
    const select = n => {
      const up = new Set([n]), down = new Set([n]);
      let ch = true; while (ch) { ch = false; for (const e of E) { const f = nid(e.from), t = nid(e.to); if (down.has(f) && !down.has(t)) { down.add(t); ch = true; } if (up.has(t) && !up.has(f)) { up.add(f); ch = true; } } }
      const on = new Set([...up, ...down]);
      main.querySelectorAll("g.node").forEach(el => { el.classList.toggle("dim", !on.has(el.dataset.node)); el.classList.toggle("sel", el.dataset.node === n); });
      main.querySelectorAll(".edge").forEach(el => { const hl = on.has(el.dataset.from) && on.has(el.dataset.to); el.classList.toggle("hl", hl); el.classList.toggle("dim", !hl); });
      inspector(info[n], up.size - 1, down.size - 1);
    };
    main.querySelectorAll("g.node").forEach(el => { el.addEventListener("click", () => select(el.dataset.node)); el.addEventListener("keydown", e => { if (e.key === "Enter" || e.key === " ") { e.preventDefault(); select(el.dataset.node); } }); });
    if (focus && info[focus]) select(focus); else $("#insp").innerHTML = `<p class="kind-badge">Inspector</p><h3>Select a node</h3><p class="muted" style="margin-top:8px">Click a task or asset to highlight everything upstream and downstream of it and see its recent runtime metrics. Use the wheel to zoom and drag to pan.</p><div class="block"><h4>Reading the graph</h4><p class="muted" style="font-size:12.5px">Each task node carries a 14-day line of the selected metric. Each asset node carries its most recent partitions. The coloured edge on the left of a node is its current state.</p></div>`;
  }
  async function inspector(I, nUp, nDown) {
    const D = await load();
    let h = `<p class="kind-badge">${I.type === "task" ? "Task" : I.asset.kind === "observed_dataset" ? "Observed dataset" : "Asset"}</p><h3>${esc(I.id)}</h3><div style="margin:6px 0 2px">${st(I.state, I.hlabel)}</div><p class="faint" style="font-size:12px">${nUp} upstream · ${nDown} downstream</p>`;
    if (I.type === "task") {
      const t = D.taskById[I.id];
      const atts = await src.relatedAll("task", I.id, "attempts");
      const done = atts.filter(a => a.duration_ms != null);
      const p = (arr, q) => { const s = arr.slice().sort((a, b) => a - b); return s[Math.floor(q * (s.length - 1))]; };
      const byW = {}; done.forEach(a => byW[a.worker.logical_id] = (byW[a.worker.logical_id] || 0) + 1);
      h += `<div class="block"${gap(GAP.time)}><h4>Runtime · 14 days</h4><dl class="kv"><dt>Attempts</dt><dd class="num">${atts.length} (${atts.filter(a => a.number > 1).length} retries)</dd><dt>Failure rate</dt><dd class="num">${pct(atts.filter(a => a.status === "failed").length, atts.length)}</dd><dt>Duration p50 / p95</dt><dd class="num">${dur(p(done.map(a => a.duration_ms), .5))} / ${dur(p(done.map(a => a.duration_ms), .95))}</dd><dt>Queue wait p50 / p95</dt><dd class="num">${dur(p(done.map(a => a.queue_wait_ms), .5))} / ${dur(p(done.map(a => a.queue_wait_ms), .95))}</dd></dl>
        <div style="margin-top:10px">${spark(D.taskSeries(I.id, "duration_p50_ms"), 280, 40, "p50 duration per day")}</div><p class="faint" style="font-size:11.5px">Daily p50 duration</p></div>
        <div class="block"${gap(GAP.worker)}><h4>Ran on</h4>${Object.entries(byW).sort((a, b) => b[1] - a[1]).map(([w, n]) => `<div style="display:flex;gap:8px;align-items:center;font-size:12.5px;margin-bottom:4px"><a class="link mono" style="width:60px" href="#/workers/${esc(D.workerByName[w].id)}">${esc(w)}</a><div style="flex:1;height:6px;background:var(--surface-3);border-radius:3px"><div style="height:6px;border-radius:3px;background:var(--seq-3);width:${n / done.length * 100}%"></div></div><span class="num faint">${n}</span></div>`).join("")}</div>
        <div class="block"><h4>Definition</h4><dl class="kv"><dt>Group</dt><dd>${esc(t.group)}</dd><dt>Code</dt><dd class="mono">${esc(t.code.ref)} @${esc(t.code.revision)}</dd><dt>Retries</dt><dd>${t.retry_policy.max_retries}</dd><dt>Recovery</dt><dd>${t.recovery === "once_only_manual" ? st("held", "Once-only, manual") : "automatic"}</dd></dl></div>
        <div class="block pill-row"><a class="btn" href="#/tasks/${esc(I.id)}">Open task</a><a class="btn" href="#/lineage?focus=task:${esc(I.id)}&depth=1">Focus</a></div>`;
    } else {
      const a = I.asset;
      h += `<p class="muted" style="font-size:12.5px;margin-top:8px">${esc(a.description)}</p>`;
      if (a.partitioning) h += `<div class="block"><h4>Recent partitions</h4><div class="pstrip">${I.ps.map(p => `<i class="p-${p.state === "completed_empty" ? "empty" : p.state === "queued" ? "missing" : p.state}" data-tip="${esc(p.key)}\n${esc(LABEL[p.state] || p.state)}"></i>`).join("")}</div></div>`;
      h += `<div class="block"><h4>Details</h4><dl class="kv"><dt>Owners</dt><dd>${a.owners.join(", ")}</dd><dt>Producer</dt><dd>${a.producer ? `<a class="link mono" href="#/tasks/${esc(a.producer.id)}">${esc(a.producer.id)}</a>` : "external"}</dd><dt>Checks</dt><dd>${a.checks.length || "none"}</dd><dt>Evidence</dt><dd>${esc(a.lineage_source.replace(/_/g, " "))}</dd></dl></div>
        <div class="block pill-row"><a class="btn" href="#/assets/${esc(a.id)}">Open asset</a><a class="btn" href="#/lineage?focus=asset:${esc(a.id)}&depth=1">Focus</a></div>`;
    }
    $("#insp").innerHTML = h;
  }

  // ================================================================= RUNS
  async function viewRuns(params) {
    const D = await load();
    const job = params.get("job") || "";
    const status = params.get("status") || "";
    const jobs = [...new Set(D.runs.map(r => r.job))];
    const rs = D.runs.filter(r => (!job || r.job === job) && (!status || r.status === status));
    const sample = rs.filter(r => r.duration_ms != null).slice(0, 80).reverse();
    const max = Math.max(...sample.map(r => r.duration_ms), 1);
    const W = 1000, H = 90;
    let html = head([["Runs"]], "Runs", `${ROOT.collections.runs.count.toLocaleString()} runs in the export window (${dateTime(ROOT.window.from)} – ${dateTime(ROOT.window.to)} UTC).`);
    html += `<div class="filterbar"><span class="seg" role="group" aria-label="Job"><button type="button" data-job="" aria-pressed="${!job}">All jobs</button>${jobs.map(j => `<button type="button" data-job="${esc(j)}" aria-pressed="${job === j}">${esc(j)}</button>`).join("")}</span>
      <span class="seg" role="group" aria-label="Status">${["", "succeeded", "failed", "running", "held", "blocked", "queued"].map(s => `<button type="button" data-status="${s}" aria-pressed="${status === s}">${s ? LABEL[s] : "Any status"}</button>`).join("")}</span></div>`;
    html += `<section class="card" style="margin-bottom:16px"><header><h2>Run duration</h2><div class="aside">latest ${sample.length} finished runs${job ? " of " + esc(job) : ""}</div></header><div class="body"><svg viewBox="0 0 ${W} ${H}" width="100%" height="${H}" class="bars" preserveAspectRatio="none" role="img" aria-label="Run durations">${sample.map((r, i) => { const h = Math.max(2, r.duration_ms / max * (H - 4)); return `<a href="#/runs/${esc(r.id)}"><rect class="b ${r.status === "failed" ? "fail" : ""}" x="${i * W / sample.length + 1}" y="${H - h}" width="${Math.max(1, W / sample.length - 2)}" height="${h}" rx="1.5" data-tip="${esc(r.id)}\n${esc(r.job)} · ${esc(LABEL[r.status])}\n${dur(r.duration_ms)}"/></a>`; }).join("")}</svg></div></section>`;
    html += `<section class="card"><div class="body flush table-wrap"><table><thead><tr><th>Status</th><th>Run</th><th>Job</th><th>Trigger</th><th>Partition</th><th>Started (UTC)</th><th class="r">Duration</th><th class="r">Tasks</th><th class="r">Failed / retried</th></tr></thead><tbody>
      ${rs.slice(0, 200).map(r => `<tr data-href="#/runs/${esc(r.id)}"><td>${st(r.status)}</td><td class="mono">${esc(r.id)}</td><td>${esc(r.job)}</td><td class="muted">${esc(r.trigger)}</td><td>${esc(r.partition || "—")}</td><td class="num">${dateTime(r.started_at)}</td><td class="r num"${gap(GAP.time)}>${dur(r.duration_ms)}</td><td class="r num">${r.counts.tasks}</td><td class="r num">${r.counts.failed || "·"} / ${r.counts.retried || "·"}</td></tr>`).join("")}
      </tbody></table></div><p class="faint" style="padding:8px 16px;font-size:12px">Showing the newest ${Math.min(200, rs.length)} matching runs from the first ${D.runs.length.toLocaleString()} loaded. Older pages load from the export's run collection on demand; job/status filters over the whole window use the export's facet index.</p></section>`;
    main.innerHTML = html;
    const set = (k, v) => { const p = new URLSearchParams(params); v ? p.set(k, v) : p.delete(k); location.hash = "#/runs" + (p.toString() ? "?" + p : ""); };
    main.querySelectorAll("[data-job]").forEach(b => b.onclick = () => set("job", b.dataset.job));
    main.querySelectorAll("[data-status]").forEach(b => b.onclick = () => set("status", b.dataset.status));
  }

  async function viewRun(id, params) {
    const D = await load();
    const r = await src.get("run", id);
    const atts = await src.relatedAll("run", id, "attempts");
    const by = params.get("by") || "task";
    const selId = params.get("attempt") || (atts.find(a => ["failed", "queued", "unknown_effects", "running"].includes(a.status)) || atts[0]).id;
    const t0 = Math.min(...atts.map(a => T(a.ready_at)));
    const t1 = Math.max(...atts.map(a => T(a.finished_at) || (["running", "queued", "blocked"].includes(a.status) || a.status === "unknown_effects" ? CUT : T(a.ready_at))), t0 + 30);
    const span = t1 - t0;
    const X = t => ((t - t0) / span * 100);
    // rows
    const rowsMap = new Map();
    for (const a of atts) {
      const k = by === "worker" ? (a.worker ? a.worker.logical_id : "(not placed)") : a.task.id + (a.partition ? " · " + a.partition.split("|").pop() : "");
      if (!rowsMap.has(k)) rowsMap.set(k, []);
      rowsMap.get(k).push(a);
    }
    const bar = a => {
      const out = [];
      const ready = T(a.ready_at), claimed = T(a.claimed_at), start = T(a.started_at), end = T(a.finished_at) || CUT;
      if (claimed && claimed - ready > 0.5) out.push(`<div class="bar wait" style="left:${X(ready)}%;width:${Math.max(.2, X(claimed) - X(ready))}%" data-tip="Queue wait ${dur((claimed - ready) * 1000)}\nready → claimed by ${esc(a.worker ? a.worker.logical_id : "")}"></div>`);
      const cls = a.coverage === "completed-empty" ? "empty" : a.status;
      const s = start || ready, e = a.status === "queued" || a.status === "blocked" || a.status === "upstream_failed" ? (a.status === "upstream_failed" ? ready + span * .02 : CUT) : end;
      out.push(`<a class="bar ${cls}" href="#/runs/${esc(r.id)}?by=${by}&attempt=${esc(a.id)}" style="left:${X(s)}%;width:${Math.max(.5, X(e) - X(s))}%" data-tip="${esc(a.task.id)} · attempt ${a.number}\n${esc(LABEL[a.status] || a.status)}${a.coverage ? " (" + a.coverage + ")" : ""}\n${a.duration_ms != null ? "ran " + dur(a.duration_ms) : ""}${a.worker ? " on " + a.worker.logical_id : ""}">${a.number > 1 ? `<span class="att">${a.number}</span>` : ""}</a>`);
      return out.join("");
    };
    let ticks = "", grid = "";
    const step = span > 7200 ? 1800 : span > 1800 ? 600 : span > 600 ? 120 : 30;
    for (let t = Math.ceil(t0 / step) * step; t <= t1; t += step) { ticks += `<span style="left:${X(t)}%">${new Date(t * 1000).toISOString().slice(11, step < 60 ? 19 : 16)}</span>`; grid += `<div class="gridline" style="left:${X(t)}%"></div>`; }
    const sel = atts.find(a => a.id === selId);
    let html = head([["Runs", "#/runs"], [r.job, "#/runs?job=" + encodeURIComponent(r.job)]], `<span class="mono">${esc(r.id)}</span> ${st(r.status)}`,
      `${esc(r.job)} · ${esc(r.trigger)}${r.partition ? " · partition " + esc(r.partition) : ""}`,
      `${r.status === "failed" ? cli(`rflow resume ${r.id}`) : ""}${cli(`rflow rerun ${r.id} --from ${atts[0].task.id} --dry-run`)}`);
    html += `<div class="grid g-4" style="margin-bottom:16px">
      <div class="card stat"${gap(GAP.time)}><div class="label">Duration</div><div class="value">${dur(r.duration_ms)}<small>${r.finished_at ? "finished " + clock(r.finished_at) + " UTC" : "not finished at cut"}</small></div></div>
      <div class="card stat"><div class="label">Tasks / attempts</div><div class="value">${r.counts.tasks}<small>${r.counts.attempts} attempts</small></div></div>
      <div class="card stat"><div class="label">Failed / retried</div><div class="value">${r.counts.failed}<small>${r.counts.retried} retries</small></div></div>
      <div class="card stat"${gap(GAP.time)}><div class="label">Total queue wait</div><div class="value">${dur(atts.reduce((s, a) => s + (a.queue_wait_ms || 0), 0))}<small>${atts.filter(a => a.worker).length ? new Set(atts.filter(a => a.worker).map(a => a.worker.logical_id)).size + " workers" : "not placed"}</small></div></div></div>`;
    html += `<div class="split"><section class="card"><header><h2>Timeline</h2><div class="aside"><span class="seg" role="group" aria-label="Group rows by"><button type="button" data-by="task" aria-pressed="${by === "task"}">By task</button><button type="button" data-by="worker" aria-pressed="${by === "worker"}">By worker</button></span></div></header>
      <div class="body flush gantt"${gap(GAP.time)}><div class="axis"><div class="lab faint">${by === "worker" ? "Worker" : "Task · partition"}</div><div class="ticks">${ticks}</div></div>
      ${[...rowsMap.entries()].map(([k, as]) => `<div class="row ${as.some(a => a.id === selId) ? "sel" : ""}"><div class="lab">${by === "worker" ? `<span class="lane-tag">${esc(k)}</span>` : `<span class="dotst" style="background:var(--${{succeeded: "ok", failed: "fail", running: "run", unknown_effects: "held"}[as[as.length - 1].status] || "queued"})"></span><span class="t">${esc(k)}</span>`}${by === "task" && as.length > 1 ? `<span class="p">×${as.length}</span>` : ""}</div><div class="track">${grid}${as.map(bar).join("")}${r.finished_at ? "" : `<div class="nowline" style="left:${X(CUT)}%" title="Export cut"></div>`}</div></div>`).join("")}
      </div><div class="body"><div class="legend"><span><i style="background:var(--ok)"></i>Succeeded</span><span><i style="background:var(--fail)"></i>Failed</span><span><i style="background:var(--run)"></i>Running at cut</span><span><i style="background:repeating-linear-gradient(135deg,var(--line-strong) 0 2px,transparent 2px 5px)"></i>Queue wait</span><span><i style="box-shadow:inset 0 0 0 1.5px var(--ok)"></i>Succeeded, empty</span><span><i style="background:var(--held)"></i>Unknown effects</span><span><i style="box-shadow:inset 0 0 0 1.5px var(--queued)"></i>Waiting / blocked</span>${r.finished_at ? "" : '<span><i style="border-left:2px solid var(--accent);width:2px;border-radius:0"></i>Export cut</span>'}</div></div></section>
      <aside class="card" id="attpanel">${sel ? await attemptPanel(sel, D) : ""}</aside></div>`;
    main.innerHTML = html;
    main.querySelectorAll("[data-by]").forEach(b => b.onclick = () => { location.hash = `#/runs/${r.id}?by=${b.dataset.by}&attempt=${selId}`; });
  }
  async function attemptPanel(a, D) {
    const outs = (await src.all("materializations")).filter(m => m.attempt.id === a.id);
    let h = `<header><h2>Attempt ${a.number} · ${esc(a.task.id)}</h2>${st(a.status)}</header><div class="body">`;
    if (a.status === "unknown_effects") h += `<div class="callout held" style="margin-bottom:12px"><i class="ico ico-lock"></i><div><b>Effects uncertain.</b> This task's recovery policy is once-only, so RustFlow will not repeat it automatically. A recovery hold blocks the protected scope until an operator resolves it. <a class="link" href="#/recovery">Open hold →</a></div></div>`;
    if (a.error) h += `<div class="callout fail" style="margin-bottom:12px"${gap(GAP.err)}><i class="ico ico-fail"></i><div><b>${esc(a.error.class)}</b><div class="mono" style="font-size:12px;margin-top:4px">${esc(a.error.message)}</div></div></div>`;
    if (a.placement) h += `<div class="callout warn" style="margin-bottom:12px"${gap(GAP.place)}><i class="ico ico-queued"></i><div><b>Why is this waiting?</b><div style="margin-top:4px">${esc(a.placement.summary)}</div>${a.placement.candidates.length ? `<a class="link" href="#/cluster?explain=${esc(a.id)}">See every worker's eligibility →</a>` : ""}</div></div>`;
    h += `<dl class="kv"><dt>Attempt</dt><dd class="mono">${esc(a.id)}</dd><dt>Invocation</dt><dd class="mono">${esc(a.invocation)}</dd>
      <dt>Worker</dt><dd${gap(GAP.worker)}>${a.worker ? `<a class="link mono" href="#/workers/${esc(a.worker.id)}">${esc(a.worker.logical_id)}</a> <span class="faint mono">${esc(a.worker.id)}</span>` : "not placed"}</dd>
      <dt>Placement rev.</dt><dd class="mono">${esc(a.placement_revision || "—")}</dd></dl><div class="hr"></div>
      <dl class="kv"${gap(GAP.time)}><dt>Ready</dt><dd class="num">${a.ready_at ? clock(a.ready_at) + ":" + a.ready_at.slice(17, 19) : "—"}</dd><dt>Claimed</dt><dd class="num">${a.claimed_at ? clock(a.claimed_at) + ":" + a.claimed_at.slice(17, 19) : "—"}</dd><dt>Started</dt><dd class="num">${a.started_at ? clock(a.started_at) + ":" + a.started_at.slice(17, 19) : "—"}</dd><dt>Finished</dt><dd class="num">${a.finished_at ? clock(a.finished_at) + ":" + a.finished_at.slice(17, 19) : "—"}</dd>
      <dt>Queue wait</dt><dd class="num">${dur(a.queue_wait_ms)}</dd><dt>Duration</dt><dd class="num">${dur(a.duration_ms)}</dd></dl><div class="hr"></div>
      <dl class="kv"${gap(GAP.res)}><dt>CPU time</dt><dd class="num">${a.resources ? dur(a.resources.cpu_ms) : "—"}</dd><dt>Peak memory</dt><dd class="num">${a.resources ? Math.round(a.resources.peak_rss_bytes / 1048576).toLocaleString() + " MiB" : "—"}</dd></dl>`;
    if (outs.length) h += `<div class="hr"></div><h4 style="font-size:12px;color:var(--ink-3);margin-bottom:6px">OUTPUTS</h4>${outs.map(m => `<div style="font-size:13px;margin-bottom:4px"><a class="link" href="#/assets/${esc(m.asset.id)}">${esc(m.asset.id)}</a> ${m.partition ? `<span class="faint">${esc(m.partition)}</span>` : ""} ${m.type === "coverage" ? st("completed_empty") : ""}</div>`).join("")}`;
    h += `<div class="hr"></div><p class="faint" style="font-size:12px">Logs are not part of this export. ${cli(`rflow inspect ${a.run.id} --attempt ${a.id}`)}</p></div>`;
    return h;
  }

  // ================================================================ TASK
  async function viewTask(id) {
    const D = await load();
    const t = await src.get("task", id);
    const atts = await src.relatedAll("task", id, "attempts");
    const done = atts.filter(a => a.duration_ms != null);
    let html = head([["Tasks"], [t.group]], `<span class="mono">${esc(id)}</span>`, `Task in group <b>${esc(t.group)}</b> · ${esc(t.code.ref)} @${esc(t.code.revision)}`, `<a class="btn" href="#/lineage?focus=task:${esc(id)}&depth=1">Lineage</a>${cli(`rflow tasks explain ${id}`)}`);
    html += `<div class="grid g-4" style="margin-bottom:16px"><div class="card stat"><div class="label">Attempts · 14d</div><div class="value">${atts.length}</div></div><div class="card stat"><div class="label">Failure rate</div><div class="value">${pct(atts.filter(a => a.status === "failed").length, atts.length)}</div></div>
      <div class="card stat"${gap(GAP.time)}><div class="label">p50 duration</div><div class="value">${dur(done.map(a => a.duration_ms).sort((a, b) => a - b)[Math.floor(done.length / 2)])}</div>${spark(D.taskSeries(id, "duration_p50_ms"), 220, 24)}</div>
      <div class="card stat"><div class="label">Inputs → outputs</div><div style="font-size:12.5px;margin-top:6px">${t.inputs.map(i => `<a class="link" href="#/assets/${esc(i.id)}">${esc(i.id)}</a>`).join("<br>")}<div class="faint">↓</div>${t.outputs.map(i => `<a class="link" href="#/assets/${esc(i.id)}">${esc(i.id)}</a>`).join("<br>")}</div></div></div>`;
    html += `<section class="card" style="margin-bottom:16px"><header><h2>Attempt duration</h2></header><div class="body"${gap(GAP.time)}>${barChart(done.slice(0, 80).reverse())}</div></section>`;
    html += `<section class="card"><div class="body flush table-wrap"><table><thead><tr><th>Status</th><th>Attempt</th><th>Run</th><th>Partition</th><th>Worker</th><th>Started</th><th class="r">Queue</th><th class="r">Duration</th></tr></thead><tbody>${atts.slice(0, 150).map(a => `<tr data-href="#/runs/${esc(a.run.id)}?attempt=${esc(a.id)}"><td>${st(a.status)}</td><td class="mono">${esc(a.id)}${a.number > 1 ? ` <span class="faint">#${a.number}</span>` : ""}</td><td class="mono">${esc(a.run.id)}</td><td>${esc(a.partition || "—")}</td><td class="mono">${a.worker ? esc(a.worker.logical_id) : "—"}</td><td class="num">${dateTime(a.started_at)}</td><td class="r num">${dur(a.queue_wait_ms)}</td><td class="r num">${dur(a.duration_ms)}</td></tr>`).join("")}</tbody></table></div></section>`;
    main.innerHTML = html;
  }

  // ============================================================= CLUSTER
  async function viewCluster(params) {
    const D = await load();
    const attempts = await src.all("attempts");
    const explainId = params.get("explain") || (attempts.find(a => a.status === "queued") || {}).id;
    const ex = explainId && attempts.find(a => a.id === explainId);
    const hours = 24, from = CUT - hours * 3600;
    const states = D.workers.map(workerState);
    let html = head([["Cluster"]], "Cluster", `${D.workers.length} registered workers on ${esc(ROOT.deployment.backend)}. Liveness is the last heartbeat recorded before the export cut; this page does not update itself.`);
    html += `<div class="grid g-4" style="margin-bottom:16px">
      <div class="card stat"><div class="label">Admitting work</div><div class="value">${states.filter(s => s === "admitting").length}<small>of ${D.workers.length}</small></div></div>
      <div class="card stat"${gap(GAP.host)}><div class="label">Slots</div><div class="value">${D.workers.reduce((s, w) => s + w.capacity.slots, 0)}<small>${attempts.filter(a => a.status === "running").length} running at cut</small></div></div>
      <div class="card stat"><div class="label">Waiting for capacity</div><div class="value">${attempts.filter(a => a.status === "queued").length}<small>${attempts.filter(a => a.status === "blocked").length} blocked by holds</small></div></div>
      <div class="card stat"${gap(GAP.host)}><div class="label">Attention</div><div class="value">${states.filter(s => s !== "admitting").length}<small>${states.filter(s => s === "stale").length} stale · ${states.filter(s => s === "draining").length} draining</small></div></div></div>`;
    html += `<div class="nodes">${D.workers.map(w => {
      const mine = attempts.filter(a => a.worker && a.worker.id === w.id);
      const day = mine.filter(a => T(a.started_at) > from);
      const running = mine.filter(a => a.status === "running").length;
      return `<a class="card node-card" href="#/workers/${esc(w.id)}"><h3><span class="mono">${esc(w.logical_id)}</span>${st(workerState(w))}</h3>
        <div class="meta">${esc(w.pools[0])} pool · groups ${w.task_groups.map(esc).join(", ")}</div>
        <div class="meta" ${gap(GAP.host)}>${esc(w.host.name)} · ${w.host.cpus} CPU · ${w.host.memory_gib} GiB · heartbeat ${ago(w.last_heartbeat_at)}</div>
        <div class="slots" aria-label="${running} of ${w.capacity.slots} slots busy at cut"${gap(GAP.host)}>${Array.from({length: w.capacity.slots}, (_, i) => `<i class="${i < running ? "on" : ""}"></i>`).join("")}</div>
        <div class="mini"><div><span class="faint">24h attempts</span><b>${day.length}</b></div><div><span class="faint">Failed</span><b>${day.filter(a => a.status === "failed").length}</b></div><div${gap(GAP.time)}><span class="faint">Busy</span><b>${busyShare(D, w, 24)}%</b></div></div></a>`;
    }).join("")}</div>`;
    // swimlane
    const X = t => Math.max(0, (t - from) / (hours * 3600) * 100);
    let ticks = ""; for (let h = 0; h <= 24; h += 3) ticks += `<span style="left:${h / 24 * 100}%">${new Date((from + h * 3600) * 1000).toISOString().slice(11, 16)}</span>`;
    html += `<section class="card" style="margin-top:16px"><header><h2>Who ran what · last 24 hours</h2><div class="aside">one row per worker; click a segment for its run</div></header><div class="body flush swim"${gap(GAP.time)}>
      ${D.workers.map(w => {
        const segs = attempts.filter(a => a.worker && a.worker.id === w.id && (T(a.finished_at) || CUT) > from);
        const off = w.admission === "draining" ? `<div class="off" style="left:${X(CUT - 26 * 3600)}%;right:0" data-tip="Draining\nadmits no new work"></div>` : workerState(w) === "stale" ? `<div class="off" style="left:${X(T(w.last_heartbeat_at))}%;right:0" data-tip="No heartbeat since ${clock(w.last_heartbeat_at)} UTC"></div>` : "";
        return `<div class="row"><div class="lab"><span class="dotst" style="background:var(--${{admitting: "ok", stale: "warn", draining: "warn"}[workerState(w)]})"></span>${esc(w.logical_id)}</div><div class="track">${off}${segs.map(a => { const s = Math.max(T(a.started_at), from), e = T(a.finished_at) || CUT; return `<a class="seg" href="#/runs/${esc(a.run.id)}?by=worker&attempt=${esc(a.id)}" style="left:${X(s)}%;width:${Math.max(.15, X(e) - X(s))}%;background:var(--${{succeeded: "ok", failed: "fail", running: "run", unknown_effects: "held"}[a.status] || "queued"})" data-tip="${esc(a.task.id)}${a.partition ? " · " + esc(a.partition) : ""}\n${esc(LABEL[a.status] || a.status)} · ${dur(a.duration_ms)}\n${clock(a.started_at)} UTC · ${esc(a.run.id)}"></a>`; }).join("")}</div></div>`;
      }).join("")}
      <div class="row"><div class="lab faint">UTC</div><div class="track" style="height:22px"><div class="gantt"><div class="axis" style="display:block;border:0"><div class="ticks">${ticks}</div></div></div></div></div></div></section>`;
    // utilization heatmap
    const hrs = []; for (let h = 0; h < 48; h++) hrs.push(Math.floor(CUT / 3600) - 47 + h);
    const cellMs = (w, h) => { const r = D.hourly.find(x => x.worker.id === w.id && T(x.hour) === h * 3600); return r ? r.busy_slot_ms : 0; };
    const maxMs = Math.max(1, ...D.workers.flatMap(w => hrs.map(h => cellMs(w, h))));
    const shade = v => v <= 0 ? "var(--surface-3)" : `var(--seq-${Math.min(5, 1 + Math.floor(v * 4.999))})`;
    html += `<div class="grid g-2" style="margin-top:16px"><section class="card"><header><h2>Attempt time by hour · 48h</h2><div class="aside">slot-minutes spent running attempts</div></header><div class="body"${gap(GAP.time)}>
      <div class="pmatrix" style="grid-template-columns:60px repeat(48, minmax(4px,1fr));gap:2px">${D.workers.map(w => `<div class="rowh mono">${esc(w.logical_id)}</div>${hrs.map(h => { const m = cellMs(w, h); return `<div class="cell" style="height:16px;border-radius:2px;background:${shade(m / maxMs)}" data-tip="${esc(w.logical_id)} · ${new Date(h * 3600000).toISOString().slice(5, 16).replace("T", " ")} UTC\n${(m / 60000).toFixed(1)} slot-minutes running (${(m / (36000 * w.capacity.slots)).toFixed(1)}% of ${w.capacity.slots} slots)"></div>`; }).join("")}`).join("")}</div>
      <div class="legend" style="margin-top:10px"><span>0</span>${[1, 2, 3, 4, 5].map(i => `<i style="background:var(--seq-${i})"></i>`).join("")}<span>${(maxMs / 60000).toFixed(0)} slot-min</span></div></div></section>`;
    html += `<section class="card"${gap(GAP.place)}><header><h2>Placement explanation</h2><div class="aside">${ex ? "as of cut" : ""}</div></header><div class="body">${ex && ex.placement ? `<p style="margin-bottom:10px"><b class="mono">${esc(ex.task.id)}</b> in <a class="link mono" href="#/runs/${esc(ex.run.id)}">${esc(ex.run.id)}</a> ${st("queued")}</p><p class="muted" style="margin-bottom:12px">${esc(ex.placement.summary)}</p>
      <ul class="why">${ex.placement.candidates.map(c => `<li><i class="ico ico-${c.eligible ? "ok" : "fail"} ${c.eligible ? "yes" : "no"}"></i><a class="link mono" href="#/workers/${esc(c.worker.id)}">${esc(c.worker.logical_id)}</a><span>${esc(c.reason)}</span></li>`).join("")}</ul>
      <p class="faint" style="font-size:12px;margin-top:10px">Eligibility = worker-supported tasks ∩ routing policy ∩ runtime compatibility. Preference never widens it. ${cli(`rflow tasks explain ${ex.task.id}`)}</p>` : `<p class="muted">Nothing is waiting for capacity at the cut.</p>`}</div></section></div>`;
    main.innerHTML = html;
  }

  async function viewWorker(id) {
    const D = await load();
    const w = await src.get("worker", id);
    const atts = await src.relatedAll("worker", id, "attempts");
    const day = atts.filter(a => CUT - T(a.started_at) < 86400);
    const mix = {}; atts.forEach(a => mix[a.task.id] = (mix[a.task.id] || 0) + 1);
    const hrs = []; for (let h = 0; h < 72; h++) hrs.push(Math.floor(CUT / 3600) - 71 + h);
    const vals = hrs.map(h => { const r = D.hourly.find(x => x.worker.id === id && T(x.hour) === h * 3600); return r ? r.busy_slot_ms / 60000 : 0; });
    const vmax = Math.max(1, ...vals);
    let html = head([["Cluster", "#/cluster"], [w.pools[0] + " pool"]], `<span class="mono">${esc(w.logical_id)}</span> ${st(workerState(w))}`, `Worker incarnation <span class="mono">${esc(w.id)}</span> · registered ${dateTime(w.registered_at)} UTC`, cli(`rflow workers inspect ${w.id}`));
    if (workerState(w) === "stale") html += `<div class="callout warn" style="margin-bottom:16px"${gap(GAP.host)}><i class="ico ico-warn"></i><div><b>No heartbeat for ${ago(w.last_heartbeat_at).replace(" ago", "")} before the cut.</b> Work it had claimed keeps its claim until the lease expires; it cannot be completed by another worker. It is the only worker eligible for group <b>ml</b>.</div></div>`;
    if (w.admission === "draining") html += `<div class="callout warn" style="margin-bottom:16px"><i class="ico ico-warn"></i><div><b>Draining.</b> Admits no new work; already admitted attempts finish normally.</div></div>`;
    html += `<div class="grid g-main"><div class="grid" style="align-content:start">
      <div class="grid g-3"><div class="card stat"><div class="label">Attempts · 24h</div><div class="value">${day.length}<small>${atts.length} in 14d</small></div></div><div class="card stat"><div class="label">Success · 14d</div><div class="value">${pct(atts.filter(a => a.status === "succeeded").length, atts.filter(a => a.finished_at).length)}</div></div><div class="card stat"${gap(GAP.time)}><div class="label">Busy · 24h</div><div class="value">${busyShare(D, w, 24)}%</div></div></div>
      <section class="card"><header><h2>Slot-minutes running per hour · 72h</h2><div class="aside">max ${Math.round(vmax)} of ${w.capacity.slots * 60}</div></header><div class="body"${gap(GAP.time)}><svg viewBox="0 0 720 90" width="100%" class="bars" role="img" aria-label="Busy share per hour"><line class="gridl" x1="0" x2="720" y1="80" y2="80"/>${vals.map((v, i) => `<rect class="b" x="${i * 10 + 1}" y="${80 - v / vmax * 76}" width="8" height="${Math.max(0.5, v / vmax * 76)}" rx="1.5" data-tip="${new Date(hrs[i] * 3600000).toISOString().slice(5, 16).replace("T", " ")} UTC\n${v.toFixed(1)} slot-minutes running"/>`).join("")}</svg></div></section>
      <section class="card"><header><h2>Attempts on this worker</h2><div class="aside">newest first</div></header><div class="body flush table-wrap"><table><thead><tr><th>Status</th><th>Task</th><th>Partition</th><th>Run</th><th>Started</th><th class="r">Queue</th><th class="r">Duration</th></tr></thead><tbody>${atts.slice(0, 120).map(a => `<tr data-href="#/runs/${esc(a.run.id)}?by=worker&attempt=${esc(a.id)}"><td>${st(a.status)}</td><td class="mono">${esc(a.task.id)}</td><td>${esc(a.partition || "—")}</td><td class="mono">${esc(a.run.id)}</td><td class="num">${dateTime(a.started_at)}</td><td class="r num">${dur(a.queue_wait_ms)}</td><td class="r num">${dur(a.duration_ms)}</td></tr>`).join("")}</tbody></table></div></section></div>
      <div class="grid" style="align-content:start"><section class="card"><header><h2>Identity and policy</h2></header><div class="body"><dl class="kv">
        <dt>Logical ID</dt><dd class="mono">${esc(w.logical_id)}</dd><dt>Incarnation</dt><dd class="mono">${esc(w.id)}</dd><dt>Pool</dt><dd>${esc(w.pools.join(", "))}</dd><dt>Task groups</dt><dd>${w.task_groups.map(g => `<span class="tag">${esc(g)}</span>`).join("")}</dd><dt>Labels</dt><dd>${w.labels.map(l => `<span class="tag">${esc(l)}</span>`).join("")}</dd><dt>Runtime</dt><dd class="mono" style="font-size:12px">${esc(w.runtime.description)}</dd></dl>
        <div class="hr"></div><dl class="kv"${gap(GAP.host)}><dt>Host</dt><dd class="mono">${esc(w.host.name)}</dd><dt>CPU / memory</dt><dd>${w.host.cpus} CPU · ${w.host.memory_gib} GiB</dd><dt>Slots</dt><dd>${w.capacity.slots}</dd><dt>Last heartbeat</dt><dd>${dateTime(w.last_heartbeat_at)} UTC (${ago(w.last_heartbeat_at)})</dd></dl></div></section>
      <section class="card"><header><h2>Task mix · 14d</h2></header><div class="body">${Object.entries(mix).sort((a, b) => b[1] - a[1]).map(([t, n]) => `<div style="display:flex;gap:8px;align-items:center;font-size:12.5px;margin-bottom:6px"><a class="link mono" style="width:140px;overflow:hidden;text-overflow:ellipsis" href="#/tasks/${esc(t)}">${esc(t)}</a><div style="flex:1;height:8px;background:var(--surface-3);border-radius:3px"><div style="height:8px;border-radius:3px;background:var(--seq-3);width:${n / atts.length * 100}%"></div></div><span class="num faint" style="width:30px;text-align:right">${n}</span></div>`).join("")}</div></section></div></div>`;
    main.innerHTML = html;
  }

  // ========================================================== AUTOMATION
  async function viewAutomation() {
    const D = await load();
    let html = head([["Automation"]], "Schedules and sensors", "Evaluation history as retained at the cut. Turning automation on or off needs the CLI on an authorized host.");
    html += `<section class="card"${gap(GAP.auto)}><div class="body flush"><table><thead><tr><th>Name</th><th>Kind</th><th>Target</th><th>Spec</th><th>State</th><th>Last evaluated</th><th>Next due</th><th>Recent runs</th></tr></thead><tbody>
      ${D.autos.map(a => { const rs = D.runs.filter(r => r.job === a.target.id).slice(0, 24).reverse(); return `<tr><td class="mono">${esc(a.id)}</td><td>${esc(a.kind)}</td><td class="mono">${esc(a.target.id)}</td><td class="mono">${esc(a.spec)}</td><td>${st(a.enabled ? "succeeded" : "queued", a.enabled ? "On" : "Off")}</td><td class="num">${ago(a.last_evaluated_at)}</td><td class="num">${a.next_due_at ? ago(a.next_due_at) : "—"}</td><td><div class="pstrip" style="width:140px">${rs.map(r => `<i class="p-${{succeeded: "materialized", failed: "failed", running: "running", held: "held"}[r.status] || "missing"}" data-tip="${esc(r.id)}\n${esc(LABEL[r.status])}"></i>`).join("")}${a.note ? "" : ""}</div>${a.note ? `<div class="faint" style="font-size:11.5px">${esc(a.note)}</div>` : ""}</td></tr>`; }).join("")}
      </tbody></table></div></section>
      <section class="card" style="margin-top:16px"><header><h2>Backfills</h2></header><div class="body flush"><table><thead><tr><th>Run</th><th>Target</th><th>Partitions</th><th>Status</th><th>Started</th></tr></thead><tbody>${D.runs.filter(r => r.backfill).map(r => `<tr data-href="#/runs/${esc(r.id)}"><td class="mono">${esc(r.id)}</td><td>${esc(r.job)}</td><td>${esc(r.partition)}</td><td>${st(r.status)}</td><td>${ago(r.started_at)}</td></tr>`).join("")}</tbody></table></div></section>`;
    main.innerHTML = html;
  }

  // ============================================================ RECOVERY
  async function viewRecovery() {
    const D = await load();
    let html = head([["Recovery"]], "Recovery holds", "Holds keep protected work from repeating automatically after an uncertain outcome. They stay open across lease expiry, new runs and backfills until an operator resolves them.");
    for (const h of D.holds) {
      const att = await src.get("attempt", h.attempt.id);
      html += `<section class="card" style="margin-bottom:16px"><header><i class="ico ico-lock" style="color:var(--held)"></i><h2 class="mono">${esc(h.id)}</h2>${st("held", h.state === "open" ? "Open" : h.state)}<div class="aside">opened ${ago(h.opened_at)}</div></header><div class="body"><div class="grid g-2">
        <div><dl class="kv"><dt>Protected scope</dt><dd><a class="link" href="#/assets/${esc(h.scope.asset.id)}">${esc(h.scope.asset.id)}</a></dd><dt>Task</dt><dd class="mono">${esc(h.task.id)}</dd><dt>Run</dt><dd><a class="link mono" href="#/runs/${esc(h.run.id)}">${esc(h.run.id)}</a></dd><dt>Attempt</dt><dd class="mono">${esc(h.attempt.id)} on ${esc(att.worker ? att.worker.logical_id : "—")}</dd><dt>Reason</dt><dd>${esc(h.reason)}</dd></dl>
        <p class="muted" style="margin-top:12px;font-size:12.5px">${h.pending_inputs.length === 1 ? "1 landing batch is" : h.pending_inputs.length + " landing batches are"} selected by this load and wait${h.pending_inputs.length === 1 ? "s" : ""}: ${h.pending_inputs.slice(0, 4).map(p => `<span class="tag mono">${esc(p.partition)}</span>`).join("")}${h.pending_inputs.length > 4 ? "…" : ""}</p></div>
        <div><h4 style="font-size:12px;color:var(--ink-3);margin-bottom:8px">RESOLVE ON AN AUTHORIZED HOST</h4><ul style="display:grid;gap:8px">
          <li class="callout"><div><b>The MERGE did apply</b> — accept the completion without re-running.<div style="margin-top:6px">${cli(`rflow recovery resolve ${h.id} --action accept-completion`)}</div></div></li>
          <li class="callout"><div><b>It did not apply</b> — authorize one more attempt, accepting possible duplicate effects.<div style="margin-top:6px">${cli(`rflow recovery resolve ${h.id} --action authorize-retry`)}</div></div></li></ul>
          <p class="faint" style="font-size:12px;margin-top:8px">This page is a static export and cannot act. Resolution is recorded with who did it and why, and appears here after the next republish.</p></div></div></div></section>`;
    }
    main.innerHTML = html;
  }

  // ============================================================== EXPORT
  async function viewExport() {
    const r = ROOT;
    let html = head([["Export"]], "About this export", "The app reads one immutable export generation. Nothing here talks to RustFlow; republishing produces a new generation, and reloading picks it up.");
    html += `<div class="grid g-2"><section class="card"><header><h2>Generation</h2></header><div class="body"><dl class="kv">
      <dt>Generation</dt><dd class="mono">${esc(r.generation)}</dd><dt>Format</dt><dd class="mono">${esc(r.format.name)} ${esc(r.format.version)} · ${esc(r.schema)}</dd>
      <dt>Deployment</dt><dd>${esc(r.deployment.namespace)} · <span class="mono">${esc(r.deployment.incarnation)}</span> · ${esc(r.deployment.backend)}</dd>
      <dt>Cut</dt><dd>${dateTime(r.cut.at)} UTC (${esc(r.cut.kind.replace("_", " "))})</dd><dt>Published</dt><dd>${dateTime(r.published_at)} UTC</dd>
      <dt>Window</dt><dd>${dateTime(r.window.from)} – ${dateTime(r.window.to)} UTC</dd><dt>Publication</dt><dd>${esc(r.publication.mode)} · base + ${r.publication.deltas} deltas · ${esc(r.publication.cadence)}</dd>
      <dt>Previous</dt><dd class="mono">${esc(r.previous_generation)}</dd></dl></div></section>
      <section class="card"><header><h2>Coverage</h2></header><div class="body"><dl class="kv">${Object.entries(r.coverage).map(([k, v]) => `<dt>${esc(k)}</dt><dd>${esc(v.replace(/_/g, " "))}</dd>`).join("")}</dl><div class="hr"></div><dl class="kv">${Object.entries(r.collections).map(([k, v]) => `<dt>${esc(k)}</dt><dd class="num">${v.count.toLocaleString()} records · ${v.pages} page${v.pages > 1 ? "s" : ""}</dd>`).join("")}</dl></div></section></div>
      <section class="card" style="margin-top:16px"><header><h2>Files read in this session</h2><div class="aside">${src.requests().length} files · each is a pre-rendered page of the read API</div></header><div class="body"><div class="code" style="max-height:320px;overflow:auto">${src.requests().map(esc).join("\n")}</div></div></section>
      <section class="card" style="margin-top:16px"><header><h2>Prototype data gaps</h2></header><div class="body"><p class="muted" style="margin-bottom:10px">Turn on <b>Show data gaps</b> in the top bar to outline every value the current RustFlow export cannot provide. “record:” means RustFlow does not record it today; “export:” means it is recorded but not exported.</p><ul style="display:grid;gap:4px;font-size:13px">${Object.values(GAP).map(g => `<li class="mono">${esc(g)}</li>`).join("")}</ul></div></section>`;
    main.innerHTML = html;
  }

  // ============================================================ PALETTE
  const pal = $("#palette"), pq = $("#pal-q"), pl = $("#pal-list");
  let palItems = [], palSel = 0;
  const PFX = {"a:": ["asset"], "t:": ["task"], "r:": ["run"], "w:": ["worker"]};
  const hrefOf = d => ({asset: "#/assets/", task: "#/tasks/", run: "#/runs/", worker: "#/workers/", automation: "#/automation#"}[d.type] + d.id);
  async function palSearch() {
    let q = pq.value, types;
    const p = Object.keys(PFX).find(k => q.startsWith(k)); if (p) { types = PFX[p]; q = q.slice(2); }
    const hits = await src.search(q, {types, limit: 40});
    const nav = !q && !types ? [["Go to", [["Overview", "#/"], ["Catalog", "#/catalog"], ["Lineage", "#/lineage"], ["Runs", "#/runs"], ["Cluster", "#/cluster"], ["Recovery holds", "#/recovery"]]]] : [];
    palItems = [];
    let html = "";
    for (const [g, xs] of nav) { html += `<li class="grp">${g}</li>`; for (const [t, h] of xs) { palItems.push(h); html += `<li role="option" data-i="${palItems.length - 1}"><span class="k">page</span>${esc(t)}</li>`; } }
    const groups = {}; hits.forEach(h => (groups[h.type] = groups[h.type] || []).push(h));
    const hl = t => { if (!q) return esc(t); const i = t.toLowerCase().indexOf(q.toLowerCase()); return i < 0 ? esc(t) : esc(t.slice(0, i)) + "<mark>" + esc(t.slice(i, i + q.length)) + "</mark>" + esc(t.slice(i + q.length)); };
    for (const [g, xs] of Object.entries(groups)) { html += `<li class="grp">${g}s</li>`; for (const d of xs.slice(0, 8)) { palItems.push(hrefOf(d)); html += `<li role="option" data-i="${palItems.length - 1}"><span class="k">${esc(d.type)}</span><span class="mono">${hl(d.title)}</span><span class="m">${esc(d.detail)}</span></li>`; } }
    pl.innerHTML = html || `<li class="grp">No matches in this export</li>`;
    palSel = 0; palMark();
  }
  const palMark = () => pl.querySelectorAll("[role=option]").forEach(li => { const on = +li.dataset.i === palSel; li.setAttribute("aria-selected", on); if (on) li.scrollIntoView({block: "nearest"}); });
  const openPal = () => { pal.showModal(); pq.value = ""; palSearch(); pq.focus(); };
  $("#open-palette").onclick = openPal;
  document.addEventListener("keydown", e => {
    if ((e.key === "k" && (e.metaKey || e.ctrlKey)) || (e.key === "/" && !/INPUT|TEXTAREA|SELECT/.test(document.activeElement.tagName))) { e.preventDefault(); openPal(); }
  });
  pq.addEventListener("input", palSearch);
  pq.addEventListener("keydown", e => {
    if (e.key === "ArrowDown") { palSel = Math.min(palItems.length - 1, palSel + 1); palMark(); e.preventDefault(); }
    if (e.key === "ArrowUp") { palSel = Math.max(0, palSel - 1); palMark(); e.preventDefault(); }
    if (e.key === "Enter" && palItems[palSel]) { location.hash = palItems[palSel]; pal.close(); }
  });
  pl.addEventListener("click", e => { const li = e.target.closest("[role=option]"); if (li) { location.hash = palItems[+li.dataset.i]; pal.close(); } });
  pal.addEventListener("click", e => { if (e.target === pal) pal.close(); });

  // ============================================================== ROUTER
  async function render(keepFocus) {
    const raw = location.hash.slice(2) || "";
    const [path, qs] = raw.split("?");
    const params = new URLSearchParams(qs || "");
    const parts = path.split("/").map(decodeURIComponent);
    const navKey = {"": "home", assets: "catalog", tasks: "lineage", workers: "cluster"}[parts[0]] || parts[0];
    document.querySelectorAll("[data-nav]").forEach(a => a.toggleAttribute("aria-current", a.dataset.nav === navKey) || a.removeAttribute("aria-current"));
    document.querySelectorAll("[data-nav]").forEach(a => { if (a.dataset.nav === navKey) a.setAttribute("aria-current", "page"); });
    try {
      if (!parts[0]) await viewHome();
      else if (parts[0] === "catalog") await viewCatalog(params);
      else if (parts[0] === "assets") await viewAsset(parts[1], parts[2]);
      else if (parts[0] === "lineage") await viewLineage(params);
      else if (parts[0] === "runs" && parts[1]) await viewRun(parts[1], params);
      else if (parts[0] === "runs") await viewRuns(params);
      else if (parts[0] === "tasks") await viewTask(parts[1]);
      else if (parts[0] === "cluster") await viewCluster(params);
      else if (parts[0] === "workers") await viewWorker(parts[1]);
      else if (parts[0] === "automation") await viewAutomation();
      else if (parts[0] === "recovery") await viewRecovery();
      else if (parts[0] === "export") await viewExport();
      else main.innerHTML = `<div class="card empty-note">No page here. <a class="link" href="#/">Go to overview</a></div>`;
    } catch (err) {
      main.innerHTML = `<div class="callout fail"><i class="ico ico-fail"></i><div><b>This page could not be read from the export.</b><div class="mono" style="margin-top:4px">${esc(err.message)}</div></div></div>`;
      console.error(err);
    }
    if (!keepFocus) { main.focus({preventScroll: true}); scrollTo(0, 0); } else { const q = $("#cat-q"); if (q) { q.focus(); q.setSelectionRange(q.value.length, q.value.length); } }
  }

  async function boot() {
    ROOT = await src.root();
    CUT = T(ROOT.cut.at);
    const age = Date.now() / 1000 - CUT;
    $("#cut").innerHTML = `<span class="pill" data-tip="Export cut\nAll data is as of ${dateTime(ROOT.cut.at)} UTC.\nRelative times (“5m ago”) are measured from the cut, not from now.\nGeneration ${ROOT.generation}"><span class="dot" style="background:var(--${age > 6 * 3600 ? "warn" : "ok"})"></span>As of ${dateTime(ROOT.cut.at)} UTC</span><span class="long faint">${age > 6 * 3600 ? "export is " + Math.round(age / 3600) + "h old" : "republished hourly"}</span>`;
    const {holds} = await load();
    $("#hold-count").textContent = holds.filter(h => h.state === "open").length || "";
    const saved = localStorage.getItem("rf-theme") || (matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light");
    document.documentElement.dataset.theme = saved;
    $("#theme").onclick = () => { const t = document.documentElement.dataset.theme === "dark" ? "light" : "dark"; document.documentElement.dataset.theme = t; localStorage.setItem("rf-theme", t); };
    $("#show-gaps").onchange = e => document.body.classList.toggle("show-gaps", e.target.checked);
    if (new URLSearchParams(location.search).has("gaps")) { $("#show-gaps").checked = true; document.body.classList.add("show-gaps"); }
    if (new URLSearchParams(location.search).get("theme")) document.documentElement.dataset.theme = new URLSearchParams(location.search).get("theme");
    addEventListener("hashchange", () => render());
    render();
  }
  boot();
})();
