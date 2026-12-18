/* RustFlow web app prototype: deterministic fake deployment simulation.
 * Step 1 of 3: data.js simulates a deployment -> export.js renders it into
 * read-model pages (the "static export") -> source.js is the only thing the
 * views talk to.
 *
 * Everything here is invented sample data shaped like a static export
 * projection. It is NOT produced by RustFlow and makes no claim about the
 * current export format. Field names follow the proposed projection in
 * docs/development/web-app-design.md (section "Export projection").
 */
(function () {
  "use strict";

  // Seeded PRNG (mulberry32) so every load renders identically.
  let seed = 20261217;
  const rnd = () => {
    seed |= 0; seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
  const pick = a => a[Math.floor(rnd() * a.length)];
  const between = (lo, hi) => lo + rnd() * (hi - lo);
  const hex = n => Array.from({length: n}, () => "0123456789abcdef"[Math.floor(rnd() * 16)]).join("");

  const MIN = 60, HOUR = 3600, DAY = 86400;
  // Export cut: the instant the snapshot was read from the coordination DB.
  const CUT = Date.UTC(2026, 11, 17, 9, 40, 0) / 1000;
  const START = CUT - 14 * DAY;

  const exportInfo = {
    generation: "g-20261217-0940-" + hex(6),
    format: "rustflow.static-catalog/2 (proposed)",
    deployment: "acme-data / prod",
    backend: "PostgreSQL 16",
    incarnation: "inc-7f3a",
    cut_at: CUT,
    published_at: CUT + 94,
    window: {from: START, to: CUT},
    previous_generation: "g-20261217-0840-" + hex(6),
    republish: "hourly (incremental: 1 base + 3 deltas)",
    archive_watermark: CUT - 2 * DAY,
    counts: {}
  };

  // ---------------------------------------------------------------- workers
  const workers = [
    {id: "etl-01", pool: "general", groups: ["ingest", "transform"], slots: 8, host: "etl-01.dc1", cpu: 16, mem: 64, labels: ["zone=a", "ssd"], runtime: "py3.13.1 / rustflow 0.9.0b1", joined: START - 30 * DAY, state: "active"},
    {id: "etl-02", pool: "general", groups: ["ingest", "transform"], slots: 8, host: "etl-02.dc1", cpu: 16, mem: 64, labels: ["zone=a"], runtime: "py3.13.1 / rustflow 0.9.0b1", joined: START - 30 * DAY, state: "active"},
    {id: "etl-03", pool: "general", groups: ["transform"], slots: 4, host: "etl-03.dc1", cpu: 8, mem: 32, labels: ["zone=b"], runtime: "py3.13.1 / rustflow 0.9.0b1", joined: START + 3 * DAY, state: "active"},
    {id: "etl-04", pool: "general", groups: ["ingest"], slots: 4, host: "etl-04.dc1", cpu: 8, mem: 32, labels: ["zone=b"], runtime: "py3.13.0 / rustflow 0.9.0a4", joined: START - 60 * DAY, state: "draining", drained_at: CUT - 26 * HOUR},
    {id: "gpu-01", pool: "ml", groups: ["ml"], slots: 1, host: "gpu-01.dc1", cpu: 32, mem: 256, labels: ["gpu=a100", "zone=a"], runtime: "py3.13.1 / rustflow 0.9.0b1 / torch 2.6", joined: START - 30 * DAY, state: "stale", last_heartbeat: CUT - 41 * MIN},
    {id: "ctl-01", pool: "control", groups: ["control"], slots: 16, host: "ctl-01.dc1", cpu: 4, mem: 8, labels: ["zone=a"], runtime: "py3.13.1 / rustflow 0.9.0b1", joined: START - 30 * DAY, state: "active"}
  ];
  for (const w of workers) {
    w.incarnation = "wi-" + hex(8);
    if (!w.last_heartbeat) w.last_heartbeat = w.state === "draining" ? w.drained_at : CUT - Math.floor(between(3, 25));
  }

  // ------------------------------------------------------------ definitions
  const groups = {
    ingest: {desc: "Source capture and landing loads"},
    transform: {desc: "Warehouse models and rollups"},
    ml: {desc: "Model training (GPU)"},
    control: {desc: "Sensors, schedules and maintenance"}
  };
  const tasks = [
    {id: "extract_orders", group: "ingest", code: "pipelines/orders.py:42", revision: "r14", inputs: ["source.orders_db"], outputs: ["landing.orders_batches"], retries: 2, owner: "data-eng"},
    {id: "load_orders", group: "ingest", code: "pipelines/orders.py:88", revision: "r14", inputs: ["landing.orders_batches"], outputs: ["warehouse.orders"], retries: 0, protected: true, owner: "data-eng"},
    {id: "snapshot_customers", group: "ingest", code: "pipelines/customers.py:17", revision: "r6", inputs: ["source.crm_customers"], outputs: ["warehouse.customers_dim"], retries: 2, owner: "data-eng"},
    {id: "build_daily_sales", group: "transform", code: "models/sales.py:30", revision: "r22", inputs: ["warehouse.orders", "warehouse.customers_dim"], outputs: ["analytics.sales_daily"], retries: 2, owner: "analytics"},
    {id: "region_rollup", group: "transform", code: "models/sales.py:101", revision: "r22", inputs: ["analytics.sales_daily"], outputs: ["analytics.revenue_by_region"], retries: 1, owner: "analytics"},
    {id: "capture_events", group: "ingest", code: "pipelines/events.py:20", revision: "r31", inputs: ["source.event_stream"], outputs: ["landing.events_batches"], retries: 3, owner: "data-eng"},
    {id: "sessionize", group: "transform", code: "models/sessions.py:15", revision: "r12", inputs: ["landing.events_batches"], outputs: ["analytics.sessions"], retries: 2, owner: "analytics"},
    {id: "train_forecast", group: "ml", code: "ml/forecast.py:12", revision: "r9", inputs: ["analytics.sales_daily", "analytics.revenue_by_region", "analytics.sessions"], outputs: ["ml.demand_forecast"], retries: 1, owner: "ml-platform"},
    {id: "publish_dashboard", group: "transform", code: "reporting/publish.py:8", revision: "r3", inputs: ["analytics.revenue_by_region", "ml.demand_forecast"], outputs: ["bi.exec_dashboard"], retries: 3, owner: "analytics"}
  ];
  const taskById = Object.fromEntries(tasks.map(t => [t.id, t]));

  const REGIONS = ["amer", "emea", "apac"];
  const assets = [
    {key: "source.orders_db", kind: "observed", group: "sources", owner: "platform", desc: "Operational orders database (external). Observed via capture reads.", partitions: null, tags: ["external", "postgres"]},
    {key: "source.crm_customers", kind: "observed", group: "sources", owner: "platform", desc: "CRM customer export, reported by OpenLineage events from the CRM sync job.", partitions: null, tags: ["external", "openlineage"]},
    {key: "source.event_stream", kind: "observed", group: "sources", owner: "platform", desc: "Clickstream topic segments on object storage (external).", partitions: null, tags: ["external", "s3"]},
    {key: "landing.events_batches", kind: "asset", group: "landing", owner: "data-eng", desc: "Accepted 15-minute clickstream microbatches (immutable segment manifests).", partitions: {type: "sparse", label: "microbatch"}, tags: ["s3", "microbatch"], producer: "capture_events"},
    {key: "analytics.sessions", kind: "asset", group: "analytics", owner: "analytics", desc: "Sessionized clickstream, merged incrementally from accepted microbatches.", partitions: null, tags: ["incremental"], producer: "sessionize", checks: ["no_overlapping_sessions"]},
    {key: "landing.orders_batches", kind: "asset", group: "landing", owner: "data-eng", desc: "Immutable landing files, one sparse partition per accepted capture poll.", partitions: {type: "sparse", label: "poll batch"}, tags: ["s3", "parquet"], producer: "extract_orders"},
    {key: "warehouse.orders", kind: "asset", group: "warehouse", owner: "data-eng", desc: "Merged orders fact table. Unpartitioned; each load merges exact accepted batches.", partitions: null, tags: ["merge", "protected"], producer: "load_orders"},
    {key: "warehouse.customers_dim", kind: "asset", group: "warehouse", owner: "data-eng", desc: "Customer dimension (type 1 snapshot).", partitions: null, tags: ["snapshot"], producer: "snapshot_customers"},
    {key: "analytics.sales_daily", kind: "asset", group: "analytics", owner: "analytics", desc: "Daily sales by order date. Ordered: each day requires the previous day's success.", partitions: {type: "daily", label: "civil day (UTC)"}, tags: ["daily", "ordered"], producer: "build_daily_sales", checks: ["row_count_positive", "no_null_customer_key", "fresh_within_26h"]},
    {key: "analytics.revenue_by_region", kind: "asset", group: "analytics", owner: "analytics", desc: "Revenue rollup, daily × region.", partitions: {type: "daily×region", label: "day × region", dims: REGIONS}, tags: ["daily"], producer: "region_rollup", checks: ["sums_match_sales_daily"]},
    {key: "ml.demand_forecast", kind: "asset", group: "ml", owner: "ml-platform", desc: "Weekly demand forecast model and predictions.", partitions: {type: "weekly", label: "ISO week"}, tags: ["model"], producer: "train_forecast", checks: ["mape_below_12pct"]},
    {key: "bi.exec_dashboard", kind: "asset", group: "reporting", owner: "analytics", desc: "Executive dashboard extract pushed to the BI tool.", partitions: null, tags: ["external-effect"], producer: "publish_dashboard"}
  ];
  const assetByKey = Object.fromEntries(assets.map(a => [a.key, a]));

  // Schema history (for asset detail).
  const schemas = {
    "analytics.sales_daily": [
      {at: START - 40 * DAY, id: "sch-" + hex(6), fields: [["order_date", "date"], ["customer_key", "int64"], ["region", "string"], ["orders", "int64"], ["revenue", "decimal(18,2)"]]},
      {at: START + 6 * DAY, id: "sch-" + hex(6), fields: [["order_date", "date"], ["customer_key", "int64"], ["region", "string"], ["orders", "int64"], ["revenue", "decimal(18,2)"], ["discount", "decimal(18,2)"]], change: "+ discount"}
    ],
    "warehouse.orders": [
      {at: START - 90 * DAY, id: "sch-" + hex(6), fields: [["order_id", "int64"], ["customer_id", "int64"], ["placed_at", "timestamp"], ["status", "string"], ["total", "decimal(18,2)"]]}
    ]
  };

  // ------------------------------------------------------------- simulation
  const runs = [], attempts = [], materializations = [], checkResults = [], holds = [], consumptions = [];
  let runSeq = 0, attemptSeq = 0;

  const eligible = (task, at) => workers.filter(w => w.groups.includes(task.group)
    && w.joined <= at && !(w.state === "draining" && at >= w.drained_at)
    && !(w.state === "stale" && at >= w.last_heartbeat));

  function place(task, readyAt) {
    const ws = eligible(task, readyAt);
    if (!ws.length) return null;
    // Soft preference: weight by declared slots (larger workers take more).
    const total = ws.reduce((s, w) => s + w.slots, 0);
    let r = rnd() * total;
    for (const w of ws) { r -= w.slots; if (r <= 0) return w; }
    return ws[ws.length - 1];
  }

  function attempt(run, task, readyAt, opts) {
    const o = opts || {};
    const w = o.worker === undefined ? place(task, readyAt) : o.worker;
    const id = "att-" + String(++attemptSeq).padStart(5, "0");
    const base = {id, run: run.id, task: task.id, number: o.number || 1, ready_at: readyAt, partition: o.partition || null};
    if (!w) {
      const a = Object.assign(base, {status: "queued", worker: null, claimed_at: null, started_at: null, finished_at: null,
        placement: o.placement || null});
      attempts.push(a); return a;
    }
    // Queue wait: usually seconds; occasional contention around busy hours.
    const hourOfDay = new Date(readyAt * 1000).getUTCHours();
    const contention = (hourOfDay === 2 || hourOfDay === 3) && rnd() < 0.5 ? between(15, 180) : rnd() < 0.05 ? between(10, 90) : 0;
    const claimed = readyAt + between(0.4, o.queueExtra || 5) + contention;
    const started = claimed + between(0.8, 3.5); // environment/process start
    const dur = o.duration;
    const finished = o.status === "running" ? null : started + dur;
    const a = Object.assign(base, {status: o.status || "succeeded", worker: w.id, worker_incarnation: w.incarnation,
      claimed_at: claimed, started_at: started, finished_at: finished, error: o.error || null,
      placement_revision: "pr-" + (task.group === "ml" ? 4 : 11), lease_renewals: Math.floor(dur / 30),
      peak_rss_mb: Math.round(between(180, task.group === "ml" ? 9000 : 1400)), cpu_s: Math.round(dur * between(0.4, 1.6)),
      exit: o.status === "failed" ? 1 : 0});
    attempts.push(a);
    return a;
  }

  function newRun(job, at, trigger, extra) {
    const r = Object.assign({id: "run-" + String(++runSeq).padStart(4, "0") + "-" + hex(4), job, created_at: at, trigger, status: "succeeded", tasks: []}, extra || {});
    runs.push(r);
    return r;
  }

  function materialize(assetKey, a, partition, extra) {
    const m = Object.assign({id: "mat-" + hex(10), asset: assetKey, partition, run: a.run, task: a.task, attempt: a.id,
      at: a.finished_at, version: "v-" + hex(8), rows: null, bytes: null, data_changed: true}, extra || {});
    materializations.push(m);
    return m;
  }

  const day = t => new Date(t * 1000).toISOString().slice(0, 10);
  const isoWeek = t => { const d = new Date(t * 1000); const j = new Date(Date.UTC(d.getUTCFullYear(), 0, 1)); return d.getUTCFullYear() + "-W" + String(Math.ceil(((d - j) / 86400000 + j.getUTCDay() + 1) / 7)).padStart(2, "0"); };

  // Hourly ingest: extract_orders -> load_orders.
  let pendingBatches = [];
  for (let t = START + 5 * MIN; t < CUT; t += HOUR) {
    const r = newRun("orders_ingest", t, "schedule: hourly");
    const ext = taskById.extract_orders;
    const heldCase = Math.abs(t - (CUT - 5 * HOUR - 55 * MIN)) < HOUR / 2;
    const empty = !heldCase && rnd() < 0.18;
    const fail = !empty && rnd() < 0.03;
    let a1 = attempt(r, ext, t + 2, {duration: between(25, 70) * (1 + 0.3 * Math.sin(t / DAY * 6.28)), status: fail ? "failed" : (t + 120 > CUT ? "running" : "succeeded"), error: fail ? "ConnectionResetError: source closed connection" : null});
    r.tasks.push(a1.id);
    if (fail) { a1 = attempt(r, ext, a1.finished_at + 30, {number: 2, duration: between(30, 60)}); r.tasks.push(a1.id); }
    if (a1.status === "running") { r.status = "running"; continue; }
    const batch = "poll-" + new Date(t * 1000).toISOString().slice(0, 13).replace("T", "T") + "h";
    if (!empty) {
      const rows = Math.round(between(800, 5200));
      materialize("landing.orders_batches", a1, batch, {rows, bytes: rows * 212});
      pendingBatches.push(batch);
    } else {
      a1.coverage = "completed-empty";
      materializations.push({id: "cov-" + hex(8), asset: "landing.orders_batches", partition: batch, run: r.id, task: a1.task, attempt: a1.id, at: a1.finished_at, empty: true});
    }
    const load = taskById.load_orders;
    if (!pendingBatches.length && !holds.some(h => h.state === "open")) {
      // Backlog empty: load still runs and confirms a no-op.
      const a2 = attempt(r, load, a1.finished_at + 1, {duration: between(4, 9)});
      a2.coverage = "no-op";
      r.tasks.push(a2.id);
      continue;
    }
    if (heldCase) {
      const a2 = attempt(r, load, a1.finished_at + 1, {duration: between(50, 90), status: "unknown", error: "Worker lease lost during destination MERGE; effects uncertain"});
      r.tasks.push(a2.id);
      r.status = "held";
      holds.push({id: "hold-" + hex(6), asset: "warehouse.orders", task: "load_orders", run: r.id, attempt: a2.id, opened_at: a2.finished_at,
        reason: "Interrupted protected load (once-only policy). Destination MERGE outcome unknown.",
        batches: pendingBatches.slice(), state: "open", actions: ["accept-completion", "authorize-retry", "mark-not-applied"]});
      pendingBatches = [];
      // Later runs are blocked for this protected scope.
      continue;
    }
    if (holds.some(h => h.state === "open")) {
      const a2 = attempt(r, load, a1.finished_at + 1, {worker: null, placement: {code: "blocked-by-hold", text: "warehouse.orders has an open recovery hold; protected loads wait for operator resolution."}});
      a2.status = "blocked";
      r.tasks.push(a2.id);
      r.status = "blocked";
      continue;
    }
    const a2 = attempt(r, load, a1.finished_at + 1, {duration: between(20, 55) + pendingBatches.length * 4});
    r.tasks.push(a2.id);
    materialize("warehouse.orders", a2, null, {rows: null, merged_batches: pendingBatches.length});
    consumptions.push({consumer: "load_orders", asset: "landing.orders_batches", batches: pendingBatches.slice(), attempt: a2.id, at: a2.finished_at});
    pendingBatches = [];
  }

  // Clickstream microbatches every 15 minutes: capture_events -> sessionize.
  for (let t = START + 2 * MIN; t < CUT - 4 * MIN; t += 15 * MIN) {
    const r = newRun("events_microbatch", t, "sensor: event_segments");
    const hod = new Date(t * 1000).getUTCHours() + new Date(t * 1000).getUTCMinutes() / 60;
    const load = 0.55 + 0.45 * Math.max(0, Math.sin((hod - 6) / 24 * 2 * Math.PI)); // daily traffic curve
    const running = t > CUT - 20 * MIN;
    const c = attempt(r, taskById.capture_events, t + 1, {duration: between(15, 40) * (0.6 + load)});
    r.tasks.push(c.id);
    const key = "mb-" + new Date(t * 1000).toISOString().slice(0, 16);
    materialize("landing.events_batches", c, key, {rows: Math.round(between(40000, 90000) * load), bytes: Math.round(between(4e6, 9e6) * load)});
    const fail = !running && rnd() < 0.015;
    let sz = attempt(r, taskById.sessionize, c.finished_at + 1, {duration: between(140, 260) * (0.5 + load), status: running ? "running" : fail ? "failed" : "succeeded",
      error: fail ? "TimeoutError: object store GET exceeded 30s for segment manifest" : null});
    r.tasks.push(sz.id);
    if (fail) { sz = attempt(r, taskById.sessionize, sz.finished_at + 20, {number: 2, duration: between(140, 260) * (0.5 + load)}); r.tasks.push(sz.id); r.retried = true; }
    if (!running) {
      const m = materialize("analytics.sessions", sz, null, {rows: Math.round(between(3000, 7000) * load)});
      checkResults.push({asset: "analytics.sessions", check: "no_overlapping_sessions", partition: null, materialization: m.id, at: sz.finished_at + 1, passed: true, severity: "error"});
    } else r.status = "running";
  }

  // Daily sales at 02:00, ordered by day.
  let failedDay = null;
  for (let d = 0; d < 14; d++) {
    const t = START + d * DAY + 2 * HOUR;
    if (t > CUT) break;
    const dayKey = day(t - DAY);
    const r = newRun("daily_sales", t, "schedule: daily 02:00 UTC", {partition: dayKey});
    const snap = attempt(r, taskById.snapshot_customers, t + 3, {duration: between(40, 75)});
    materialize("warehouse.customers_dim", snap, null, {rows: Math.round(between(51000, 52000)), data_changed: rnd() < 0.7});
    let b = attempt(r, taskById.build_daily_sales, snap.finished_at + 1, {duration: between(140, 260), partition: dayKey,
      status: d === 9 ? "failed" : "succeeded", error: d === 9 ? "MemoryError: join exceeded worker memory limit (12 GiB)" : null});
    r.tasks.push(snap.id, b.id);
    if (d === 9) { b = attempt(r, taskById.build_daily_sales, b.finished_at + 60, {number: 2, duration: between(230, 300), partition: dayKey}); r.tasks.push(b.id); r.retried = true; }
    const rows = Math.round(between(2600, 4100));
    const mm = materialize("analytics.sales_daily", b, dayKey, {rows});
    for (const c of assetByKey["analytics.sales_daily"].checks) {
      const pass = !(c === "fresh_within_26h" && d === 9);
      checkResults.push({asset: "analytics.sales_daily", check: c, partition: dayKey, materialization: mm.id, at: b.finished_at + 2, passed: pass, severity: c === "fresh_within_26h" ? "warn" : "error", detail: pass ? null : "Materialized 27h 10m after the previous partition"});
    }
    // Region rollup, one attempt per region; day 11 emea fails (no retry left).
    let regionFailed = false;
    for (const reg of REGIONS) {
      const p = dayKey + "|" + reg;
      const fail = d === 11 && reg === "emea";
      const a = attempt(r, taskById.region_rollup, b.finished_at + 1, {duration: between(30, 80), partition: p, status: fail ? "failed" : "succeeded", error: fail ? "AssertionError: currency table missing EUR rate for " + dayKey : null});
      r.tasks.push(a.id);
      if (fail) { regionFailed = true; failedDay = dayKey; const a2 = attempt(r, taskById.region_rollup, a.finished_at + 45, {number: 2, duration: between(10, 20), partition: p, status: "failed", error: "AssertionError: currency table missing EUR rate for " + dayKey}); r.tasks.push(a2.id); continue; }
      const rm = materialize("analytics.revenue_by_region", a, p, {rows: Math.round(between(40, 90))});
      checkResults.push({asset: "analytics.revenue_by_region", check: "sums_match_sales_daily", partition: p, materialization: rm.id, at: a.finished_at + 1, passed: true, severity: "error"});
    }
    const lastAt = Math.max(...r.tasks.map(id => attempts.find(a => a.id === id).finished_at || 0));
    if (regionFailed) {
      const sk = attempt(r, taskById.publish_dashboard, lastAt, {worker: null});
      sk.status = "upstream_failed"; r.tasks.push(sk.id); r.status = "failed";
    } else {
      const pb = attempt(r, taskById.publish_dashboard, lastAt + 1, {duration: between(12, 30), status: d === 4 ? "failed" : "succeeded", error: d === 4 ? "HTTP 503 from BI upload endpoint" : null});
      r.tasks.push(pb.id);
      let ok = pb;
      if (d === 4) { ok = attempt(r, taskById.publish_dashboard, pb.finished_at + 30, {number: 2, duration: between(12, 30)}); r.tasks.push(ok.id); r.retried = true; }
      materialize("bi.exec_dashboard", ok, null, {});
    }
  }

  // Backfill repairing the failed region day, running now.
  if (failedDay) {
    const t = CUT - 22 * MIN;
    const r = newRun("backfill: revenue_by_region", t, "backfill bf-" + hex(4) + " by m.chen", {partition: failedDay + " (3 partitions)", status: "running", backfill: true});
    ["amer", "apac", "emea"].forEach((reg, i) => { // emea (the failed one) is still running at the cut
      const p = failedDay + "|" + reg;
      const a = attempt(r, taskById.region_rollup, t + 5 + i * 2, {duration: between(30, 60), partition: p, status: i < 2 ? "succeeded" : "running"});
      r.tasks.push(a.id);
      if (i < 2) materialize("analytics.revenue_by_region", a, p, {rows: Math.round(between(40, 90))});
    });
  }

  // Weekly forecast (Mondays 04:00); the latest one is queued: gpu-01 is stale.
  for (let d = 0; d < 14; d++) {
    const t = START + d * DAY + 4 * HOUR;
    if (new Date(t * 1000).getUTCDay() !== 1 || t > CUT) continue;
    const r = newRun("weekly_forecast", t, "schedule: Mon 04:00 UTC", {partition: isoWeek(t)});
    const a = attempt(r, taskById.train_forecast, t + 4, {duration: between(1500, 2400), partition: isoWeek(t)});
    r.tasks.push(a.id);
    const m = materialize("ml.demand_forecast", a, isoWeek(t), {});
    checkResults.push({asset: "ml.demand_forecast", check: "mape_below_12pct", partition: isoWeek(t), materialization: m.id, at: a.finished_at + 3, passed: true, severity: "error", value: (8 + rnd() * 3).toFixed(1) + "%"});
  }
  {
    const t = CUT - 35 * MIN;
    const r = newRun("weekly_forecast", t, "manual: m.chen (rerun --from train_forecast)", {partition: isoWeek(CUT), status: "queued"});
    const a = attempt(r, taskById.train_forecast, t + 4, {worker: null, partition: isoWeek(CUT), placement: {
      code: "no-eligible-capacity",
      text: "Queued 35m. 1 worker is eligible by policy (group ml): gpu-01, last heartbeat 41m before the cut. No other worker supports group ml.",
      candidates: [
        {worker: "gpu-01", eligible: true, reason: "Eligible: group ml, gpu=a100. Heartbeat stale (41m) — not claiming."},
        {worker: "etl-01", eligible: false, reason: "Task group ml not in worker profile (ingest, transform)."},
        {worker: "etl-02", eligible: false, reason: "Task group ml not in worker profile (ingest, transform)."},
        {worker: "etl-03", eligible: false, reason: "Task group ml not in worker profile (transform)."},
        {worker: "etl-04", eligible: false, reason: "Draining since 26h before the cut; admits no new work."},
        {worker: "ctl-01", eligible: false, reason: "Control pool: sensors, schedules and maintenance only."}
      ]}});
    r.tasks.push(a.id);
  }

  // Run status roll-up.
  const attById = Object.fromEntries(attempts.map(a => [a.id, a]));
  for (const r of runs) {
    const as = r.tasks.map(id => attById[id]);
    const ends = as.map(a => a.finished_at).filter(Boolean);
    r.started_at = Math.min(...as.map(a => a.started_at || a.ready_at));
    r.finished_at = ["running", "queued", "blocked"].includes(r.status) || as.some(a => a.status === "running") ? null : Math.max(...ends, r.started_at);
    if (as.some(a => a.status === "running")) r.status = "running";
    r.attempt_count = as.length;
    r.task_count = new Set(as.map(a => a.task + "|" + (a.partition || ""))).size;
  }

  // Sensors and schedules (for overview / automation).
  const automations = [
    {id: "orders_hourly", kind: "schedule", target: "orders_ingest", cron: "5 * * * *", last: CUT - 35 * MIN, next: CUT + 25 * MIN, state: "on"},
    {id: "sales_daily", kind: "schedule", target: "daily_sales", cron: "0 2 * * *", last: CUT - 7 * HOUR - 40 * MIN, next: CUT + 16 * HOUR + 20 * MIN, state: "on"},
    {id: "forecast_weekly", kind: "schedule", target: "weekly_forecast", cron: "0 4 * * MON", last: CUT - 5 * HOUR - 40 * MIN, next: CUT + 6 * DAY + 18 * HOUR, state: "on"},
    {id: "event_segments", kind: "sensor", target: "events_microbatch", cron: "every 1m", last: CUT - 40, next: null, state: "on", note: "Requests a microbatch per closed 15-minute segment window"},
    {id: "crm_export_sensor", kind: "sensor", target: "snapshot_customers", cron: "every 5m", last: CUT - 3 * MIN, next: null, state: "on", note: "Waits for CRM export manifest; 288 evaluations/day, 1 request"}
  ];

  exportInfo.counts = {runs: runs.length, attempts: attempts.length, assets: assets.length, materializations: materializations.length, workers: workers.length, checks: checkResults.length};

  // Raw simulation state. Only export.js reads this; views never do.
  window.RF_SIM = {exportInfo, workers, groups, tasks, taskById, assets, assetByKey, schemas, runs, attempts, attById,
    materializations, checkResults, holds, consumptions, automations, REGIONS, CUT, START};
})();
