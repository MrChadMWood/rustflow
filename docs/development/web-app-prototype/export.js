/* RustFlow web app prototype — step 2 of 3: render the simulated deployment
 * into a static export laid out as pre-rendered pages of a read API.
 *
 * Every file below mirrors one future HTTP response of the proposed
 * `rustflow.read/1` API (see web-app-design.md, "Export contract"):
 *
 *   export.json                                  GET /v1/export
 *   collections/<c>/page-0001.json               GET /v1/<c>?cursor=…
 *   resources/<type>/<key>.json                  GET /v1/<c>/<id>
 *   relations/<type>/<key>/<rel>/page-0001.json  GET /v1/<c>/<id>/<rel>?cursor=…
 *   derived/…                                    rebuildable indexes/rollups;
 *                                                a live server may answer
 *                                                these with queries instead.
 *
 * Canonical records hold no layout, no positional arrays and no view-only
 * blobs. Times are RFC 3339 UTC strings ("…Z", millisecond precision);
 * durations are integer milliseconds with a `_ms` suffix; enums are the
 * public lifecycle vocabulary, not internal table states.
 *
 * The prototype keeps the files in memory (RF_FILES) so it also opens from
 * file://. A real export writes the same paths to disk / object storage.
 */
(function () {
  "use strict";
  const S = window.RF_SIM;
  const API = "rustflow.read/1";
  const files = {};
  const iso = t => t == null ? null : new Date(Math.round(t * 1000)).toISOString();
  const ms = (a, b) => (a == null || b == null) ? null : Math.round((b - a) * 1000);
  // Deterministic, documented id -> path-segment function. Only the static
  // source knows it; resources and views only ever carry ids.
  const key = id => id.replace(/[^A-Za-z0-9._-]/g, c => "~" + c.charCodeAt(0).toString(16).padStart(2, "0"));
  const ref = (type, id) => ({type, id});
  const put = (path, body) => { files[path] = JSON.parse(JSON.stringify(Object.assign({schema: API}, body))); };
  const PAGE = {runs: 50, attempts: 200, default: 100};

  function collection(name, items, extra) {
    const size = PAGE[name] || PAGE.default;
    const pages = Math.max(1, Math.ceil(items.length / size));
    for (let i = 0; i < pages; i++) {
      put(`collections/${name}/page-${String(i + 1).padStart(4, "0")}.json`, Object.assign({
        kind: "page", collection: name,
        items: items.slice(i * size, (i + 1) * size).map(r => r.id),
        data: items.slice(i * size, (i + 1) * size),
        page: {number: i + 1, size, count: pages, total: items.length,
          next: i + 1 < pages ? `collections/${name}/page-${String(i + 2).padStart(4, "0")}.json` : null}
      }, extra || {}));
    }
    for (const r of items) put(`resources/${r.type}/${key(r.id)}.json`, {kind: "resource", data: r});
    return {count: items.length, first: `collections/${name}/page-0001.json`, pages};
  }
  function relation(type, id, rel, items) {
    const base = `relations/${type}/${key(id)}/${rel}`;
    const size = 200, pages = Math.max(1, Math.ceil(items.length / size));
    for (let i = 0; i < pages; i++) put(`${base}/page-${String(i + 1).padStart(4, "0")}.json`, {
      kind: "page", subject: ref(type, id), relation: rel,
      data: items.slice(i * size, (i + 1) * size),
      page: {number: i + 1, size, count: pages, total: items.length,
        next: i + 1 < pages ? `${base}/page-${String(i + 2).padStart(4, "0")}.json` : null}
    });
  }

  // Public lifecycle vocabulary (plan §6.1) — not native table states.
  const statusOf = a => ({unknown: "unknown_effects"}[a.status] || a.status);

  // ------------------------------------------------------------ resources
  const workers = S.workers.map(w => ({
    type: "worker", id: w.incarnation, logical_id: w.id, deployment: S.exportInfo.incarnation,
    pools: [w.pool], task_groups: w.groups, labels: w.labels,
    runtime: {implementation: "cpython", description: w.runtime},
    registered_at: iso(w.joined),
    admission: w.state === "draining" ? "draining" : "admitting",
    // NEW RECORDED DATA (not in the native store today): host identity,
    // declared capacity and heartbeat history.
    host: {name: w.host, cpus: w.cpu, memory_gib: w.mem},
    capacity: {slots: w.slots},
    last_heartbeat_at: iso(w.last_heartbeat),
    links: {attempts: `workers/${w.incarnation}/attempts`}
  }));
  const workerInc = Object.fromEntries(S.workers.map(w => [w.id, w.incarnation]));

  const tasks = S.tasks.map(t => ({
    type: "task", id: t.id, group: t.group, owners: [t.owner],
    code: {ref: t.code, revision: t.revision},
    retry_policy: {max_retries: t.retries},
    recovery: t.protected ? "once_only_manual" : "automatic",
    inputs: t.inputs.map(k => ref("asset", k)), outputs: t.outputs.map(k => ref("asset", k)),
    links: {attempts: `tasks/${t.id}/attempts`}
  }));

  const invocationId = a => `${a.run}/${a.task}${a.partition ? "/" + a.partition : ""}`;
  const attempts = S.attempts.map(a => ({
    type: "attempt", id: a.id, run: ref("run", a.run), task: ref("task", a.task),
    invocation: invocationId(a), partition: a.partition, number: a.number,
    status: statusOf(a), coverage: a.coverage || null,
    worker: a.worker ? {type: "worker", id: workerInc[a.worker], logical_id: a.worker} : null,
    placement_revision: a.placement_revision || null,
    // NEW RECORDED DATA: lifecycle instants. Durations are derived from them.
    ready_at: iso(a.ready_at), claimed_at: iso(a.claimed_at), started_at: iso(a.started_at), finished_at: iso(a.finished_at),
    queue_wait_ms: ms(a.ready_at, a.claimed_at), duration_ms: ms(a.started_at, a.finished_at),
    error: a.error ? {class: a.error.split(":")[0], message: a.error} : null,
    resources: a.worker ? {cpu_ms: a.cpu_s * 1000, peak_rss_bytes: a.peak_rss_mb * 1048576} : null,
    placement: a.placement ? {reason: a.placement.code, summary: a.placement.text,
      candidates: (a.placement.candidates || []).map(c => ({worker: {type: "worker", id: workerInc[c.worker], logical_id: c.worker}, eligible: c.eligible, reason: c.reason})),
      as_of: iso(S.CUT)} : null
  }));
  const attemptById = Object.fromEntries(attempts.map(a => [a.id, a]));

  const runs = S.runs.slice().sort((a, b) => b.created_at - a.created_at).map(r => ({
    type: "run", id: r.id, deployment: S.exportInfo.incarnation, job: r.job, trigger: r.trigger,
    partition: r.partition || null, backfill: !!r.backfill,
    status: r.status, created_at: iso(r.created_at), started_at: iso(r.started_at), finished_at: iso(r.finished_at),
    duration_ms: ms(r.started_at, r.finished_at),
    counts: {tasks: r.task_count, attempts: r.attempt_count,
      failed: r.tasks.filter(id => ["failed", "upstream_failed"].includes(attemptById[id].status)).length,
      retried: r.tasks.filter(id => attemptById[id].number > 1).length},
    links: {attempts: `runs/${r.id}/attempts`}
  }));

  const mats = S.materializations.map(m => m.empty ? ({
    type: "coverage", id: m.id, asset: ref("asset", m.asset), partition: m.partition, outcome: "completed_empty",
    run: ref("run", m.run), task: ref("task", m.task), attempt: ref("attempt", m.attempt), accepted_at: iso(m.at)
  }) : ({
    type: "materialization", id: m.id, asset: ref("asset", m.asset), partition: m.partition,
    version: m.version, data_changed: m.data_changed !== false,
    run: ref("run", m.run), task: ref("task", m.task), attempt: ref("attempt", m.attempt), accepted_at: iso(m.at),
    metadata: {rows: m.rows, bytes: m.bytes, merged_batches: m.merged_batches || null}
  }));

  const checks = S.checkResults.map((c, i) => ({
    type: "check_result", id: "chk-" + String(i + 1).padStart(5, "0"), asset: ref("asset", c.asset), check: c.check,
    partition: c.partition, materialization: ref("materialization", c.materialization),
    outcome: c.passed ? "passed" : "failed", severity: c.severity, evaluated_at: iso(c.at),
    detail: c.detail || null, value: c.value || null
  }));

  const holds = S.holds.map(h => ({
    type: "recovery_hold", id: h.id, state: h.state, scope: {asset: ref("asset", h.asset)},
    task: ref("task", h.task), run: ref("run", h.run), attempt: ref("attempt", h.attempt), opened_at: iso(h.opened_at),
    reason: h.reason, pending_inputs: h.batches.map(b => ({asset: ref("asset", "landing.orders_batches"), partition: b})),
    resolutions: h.actions
  }));

  // Partition status per asset: a read-model projection over accepted evidence.
  function partitionsFor(a) {
    const rows = new Map();
    const set = (p, st, extra) => rows.set(p, Object.assign({key: p, state: st}, rows.get(p) && st === "failed" ? {} : {}, extra || {}));
    for (const at of S.attempts) {
      if (!a.producer || at.task !== a.producer) continue;
      const p = at.partition || (a.key === "landing.orders_batches" ? null : null);
      if (!p) continue;
      const cur = rows.get(p);
      if (at.status === "failed" && (!cur || cur.state !== "materialized")) set(p, "failed", {attempt: ref("attempt", at.id)});
      if (at.status === "running" && (!cur || cur.state !== "materialized")) set(p, "running", {attempt: ref("attempt", at.id)});
      if (at.status === "queued" && (!cur || cur.state !== "materialized")) set(p, "queued", {attempt: ref("attempt", at.id)});
    }
    for (const m of S.materializations) {
      if (m.asset !== a.key || !m.partition) continue;
      rows.set(m.partition, {key: m.partition, state: m.empty ? "completed_empty" : "materialized",
        latest: m.empty ? ref("coverage", m.id) : ref("materialization", m.id), accepted_at: iso(m.at)});
    }
    if (a.key === "landing.orders_batches") {
      const consumed = new Set(S.consumptions.flatMap(c => c.batches));
      const held = new Set(S.holds.flatMap(h => h.batches));
      for (const r of rows.values()) if (r.state === "materialized") r.consumption = consumed.has(r.key) ? "confirmed" : held.has(r.key) ? "held" : "pending";
    }
    return [...rows.values()].sort((x, y) => x.key < y.key ? -1 : 1);
  }

  const assets = S.assets.map(a => {
    const latest = S.materializations.filter(m => m.asset === a.key && !m.empty).sort((x, y) => y.at - x.at)[0];
    return {
      type: "asset", id: a.key, key: a.key.split("."), kind: a.kind === "observed" ? "observed_dataset" : "asset",
      group: a.group, owners: [a.owner], description: a.desc, tags: a.tags,
      partitioning: a.partitions ? {kind: a.partitions.type, label: a.partitions.label, dimensions: a.partitions.dims ? [{name: "day"}, {name: "region", values: a.partitions.dims}] : [{name: a.partitions.label}]} : null,
      producer: a.producer ? ref("task", a.producer) : null,
      consumers: S.tasks.filter(t => t.inputs.includes(a.key)).map(t => ref("task", t.id)),
      checks: a.checks || [],
      latest_materialization: latest ? ref("materialization", latest.id) : null,
      lineage_source: a.kind === "observed" ? (a.tags.includes("openlineage") ? "openlineage_import" : "capture_observation") : "declared",
      links: {materializations: `assets/${a.key}/materializations`, partitions: `assets/${a.key}/partitions`,
        checks: `assets/${a.key}/check_results`, schema_history: `assets/${a.key}/schema_history`}
    };
  });

  const automations = S.automations.map(a => ({
    type: "automation", id: a.id, kind: a.kind, target: a.kind === "sensor" ? ref("task", a.target) : {type: "job", id: a.target},
    spec: a.cron, enabled: a.state === "on", last_evaluated_at: iso(a.last), next_due_at: iso(a.next), note: a.note || null
  }));

  // ------------------------------------------------------------ write files
  const collections = {
    assets: collection("assets", assets), tasks: collection("tasks", tasks), runs: collection("runs", runs),
    attempts: collection("attempts", attempts), workers: collection("workers", workers),
    materializations: collection("materializations", mats), check_results: collection("check_results", checks),
    recovery_holds: collection("recovery_holds", holds), automations: collection("automations", automations)
  };
  for (const r of runs) relation("run", r.id, "attempts", attempts.filter(a => a.run.id === r.id));
  for (const w of workers) relation("worker", w.id, "attempts", attempts.filter(a => a.worker && a.worker.id === w.id).sort((x, y) => (y.started_at || "") < (x.started_at || "") ? -1 : 1));
  for (const t of tasks) relation("task", t.id, "attempts", attempts.filter(a => a.task.id === t.id).sort((x, y) => (y.ready_at || "") < (x.ready_at || "") ? -1 : 1));
  for (const a of S.assets) {
    relation("asset", a.key, "materializations", mats.filter(m => m.asset.id === a.key).sort((x, y) => y.accepted_at < x.accepted_at ? -1 : 1));
    relation("asset", a.key, "partitions", partitionsFor(a));
    relation("asset", a.key, "check_results", checks.filter(c => c.asset.id === a.key).sort((x, y) => y.evaluated_at < x.evaluated_at ? -1 : 1));
    relation("asset", a.key, "schema_history", (S.schemas[a.key] || []).map(s => ({type: "schema_observation", id: s.id, observed_at: iso(s.at), change: s.change || null, fields: s.fields.map(([name, type]) => ({name, type}))})));
  }

  // ------------------------------------------------------------ derived (rebuildable)
  // Search: term -> postings. Large exports shard this by term prefix.
  const docs = [
    ...assets.map(a => ({type: "asset", id: a.id, title: a.id, detail: a.group + " · " + a.owners[0]})),
    ...tasks.map(t => ({type: "task", id: t.id, title: t.id, detail: "task · " + t.group})),
    ...workers.map(w => ({type: "worker", id: w.id, title: w.logical_id, detail: (w.pools[0]) + " · " + w.host.name})),
    ...runs.slice(0, 400).map(r => ({type: "run", id: r.id, title: r.id, detail: r.job + " · " + r.status})),
    ...automations.map(a => ({type: "automation", id: a.id, title: a.id, detail: a.kind + " · " + a.spec}))
  ];
  put("derived/search/index.json", {kind: "derived", derived_from: Object.keys(collections), docs});

  // Lineage graph: adjacency only. Layout is computed by the client (or a
  // server) and is never part of the export contract.
  const nodes = [...assets.map(a => ({ref: ref("asset", a.id)})), ...tasks.map(t => ({ref: ref("task", t.id)}))];
  const edges = [];
  for (const t of S.tasks) {
    for (const i of t.inputs) edges.push({from: ref("asset", i), to: ref("task", t.id), layer: "declared", evidence: "definition " + t.revision});
    for (const o of t.outputs) edges.push({from: ref("task", t.id), to: ref("asset", o), layer: "declared", evidence: "definition " + t.revision});
  }
  edges.push({from: ref("asset", "source.crm_customers"), to: ref("task", "snapshot_customers"), layer: "observed", evidence: "OpenLineage RunEvent COMPLETE (crm-sync)", confidence: "reported"});
  edges.push({from: ref("asset", "source.orders_db"), to: ref("task", "extract_orders"), layer: "execution", evidence: "capture cursor revisions", confidence: "verified"});
  put("derived/lineage/graph.json", {kind: "derived", derived_from: ["assets", "tasks", "materializations"], nodes, edges});

  // Metric rollups: per task per UTC day, and per worker per hour.
  const byTaskDay = {};
  for (const a of attempts) {
    if (!a.started_at) continue;
    const k = a.task.id + "|" + a.started_at.slice(0, 10);
    const r = byTaskDay[k] || (byTaskDay[k] = {task: ref("task", a.task.id), day: a.started_at.slice(0, 10), attempts: 0, failed: 0, retried: 0, durations_ms: [], queue_wait_ms: []});
    r.attempts++; if (a.status === "failed") r.failed++; if (a.number > 1) r.retried++;
    if (a.duration_ms != null) r.durations_ms.push(a.duration_ms);
    if (a.queue_wait_ms != null) r.queue_wait_ms.push(a.queue_wait_ms);
  }
  const q = (arr, p) => { if (!arr.length) return null; const s = arr.slice().sort((x, y) => x - y); return s[Math.min(s.length - 1, Math.floor(p * s.length))]; };
  const taskDaily = Object.values(byTaskDay).map(r => ({task: r.task, day: r.day, attempts: r.attempts, failed: r.failed, retried: r.retried,
    duration_p50_ms: q(r.durations_ms, .5), duration_p95_ms: q(r.durations_ms, .95), queue_wait_p50_ms: q(r.queue_wait_ms, .5), queue_wait_p95_ms: q(r.queue_wait_ms, .95)}));
  put("derived/metrics/task-daily.json", {kind: "derived", derived_from: ["attempts"], unit_note: "durations in ms", data: taskDaily});
  const busy = {};
  for (const a of attempts) {
    if (!a.worker || !a.started_at) continue;
    const s = Date.parse(a.started_at) / 1000, e = a.finished_at ? Date.parse(a.finished_at) / 1000 : S.CUT;
    for (let h = Math.floor(s / 3600); h * 3600 < e; h++) {
      const k = a.worker.id + "|" + h;
      busy[k] = (busy[k] || 0) + Math.min(e, (h + 1) * 3600) - Math.max(s, h * 3600);
    }
  }
  put("derived/metrics/worker-hourly.json", {kind: "derived", derived_from: ["attempts", "workers"], data: Object.entries(busy).map(([k, v]) => {
    const [w, h] = k.split("|");
    return {worker: ref("worker", w), hour: iso(+h * 3600), busy_slot_ms: Math.round(v * 1000)};
  })});

  // Run outcomes per job per UTC day (so 14-day views never page every run).
  const rd = {};
  for (const r of runs) {
    const k = r.job + "|" + r.created_at.slice(0, 10);
    const x = rd[k] || (rd[k] = {job: r.job, day: r.created_at.slice(0, 10), runs: 0, by_status: {}, duration_ms_sum: 0, finished: 0});
    x.runs++; x.by_status[r.status] = (x.by_status[r.status] || 0) + 1;
    if (r.duration_ms != null) { x.duration_ms_sum += r.duration_ms; x.finished++; }
  }
  put("derived/metrics/run-daily.json", {kind: "derived", derived_from: ["runs"], data: Object.values(rd)});

  // ------------------------------------------------------------ root
  const E = S.exportInfo;
  put("export.json", {
    kind: "export", generation: E.generation, format: {name: "rustflow.export", version: "1.0"},
    deployment: {namespace: E.deployment, incarnation: E.incarnation, backend: E.backend},
    cut: {at: iso(E.cut_at), kind: "single_snapshot", watermarks: {hot_history_from: iso(E.archive_watermark), archive_until: iso(E.archive_watermark)}},
    published_at: iso(E.published_at), previous_generation: E.previous_generation,
    publication: {mode: "incremental", base: E.generation.replace(/-[a-f0-9]+$/, "-base"), deltas: 3, cadence: "hourly"},
    window: {from: iso(E.window.from), to: iso(E.window.to)},
    coverage: {native: "complete_within_window", archive: "manifests_pinned", observations: "openlineage_through_cut", logs: "not_exported"},
    collections,
    derived: {search: "derived/search/index.json", lineage: "derived/lineage/graph.json",
      task_daily: "derived/metrics/task-daily.json", run_daily: "derived/metrics/run-daily.json", worker_hourly: "derived/metrics/worker-hourly.json"}
  });

  window.RF_FILES = files;
  delete window.RF_SIM; // views cannot reach the simulation
})();
