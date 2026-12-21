// Deterministic simulated deployments used ONLY to generate schema-valid
// fixture exports for tests and screenshots. Nothing here is produced by
// RustFlow. The demo profile ports the design prototype's simulation
// (docs/development/web-app-prototype/data.js); the large profile is a
// synthetic export sized to the design's beta scale targets (§10).

export interface SimWorker {
  incarnation: string; logical: string; pool: string; groups: string[]; slots: number; host: string;
  cpus: number; memGiB: number; labels: string[]; runtime: string; registered: number; lastHeartbeat: number;
  admission: "admitting" | "draining";
}
export interface SimTask {
  id: string; group: string; owner: string; code: string; revision: string; inputs: string[]; outputs: string[];
  retries: number; protected?: boolean;
}
export interface SimAsset {
  key: string; kind: "asset" | "observed_dataset"; group: string; owner: string; desc: string;
  partitioning: null | { kind: string; name: string; values?: string[] }[]; tags: string[]; producer?: string; checks?: string[];
  /** Declared roles (structural columns) and the task parameters bound to the asset. */
  structure?: { revision: string; roles: Record<string, string[]>; bound: { task: string; parameter: string; uses: Record<string, string[]>; origin: "python" | "yaml" | "none" }[] };
}
export interface SimAttempt {
  id: string; run: string; task: string; revision: string; partition: string | null; number: number; status: string;
  worker: SimWorker | null; ready: number; claimed: number | null; started: number | null; finished: number | null;
  error: { class: string; message: string } | null; cpuMs: number | null; rss: number | null; outcome: string | null;
  placement: null | { reason: string; summary: string; candidates?: { worker: SimWorker; eligible: boolean; reason: string; summary: string }[] };
  placementRevision: string | null;
}
export interface SimRun {
  id: string; job: string; trigger: { kind: string; source?: { type: string; id: string } | null; actor?: string | null };
  partition: string | null; created: number; status: string; attempts: SimAttempt[]; backfill?: string;
}
export interface SimMat {
  id: string; asset: string; partition: string | null; attempt: SimAttempt; at: number; version: string;
  rows: number | null; bytes: number | null; dataChanged: boolean; empty?: boolean;
}
export interface SimCheck { asset: string; check: string; partition: string | null; mat: SimMat; at: number; passed: boolean; severity: "error" | "warn"; detail?: string | null; value?: string | null }
export interface SimHold { id: string; asset: string; task: string; run: string; attempt: SimAttempt; opened: number; reason: string; summary: string; batches: string[]; state: "open" | "resolved"; actions: string[] }
export interface SimAutomation { id: string; kind: "schedule" | "sensor"; target: { type: string; id: string }; spec: string; last: number; next: number | null; enabled: boolean; note?: string }
export interface SimBackfill { id: string; target: string; partitions: string[]; actor: string; created: number; runs: string[] }
export interface Sim {
  profile: string; cut: number; start: number; generation: string; previousGeneration: string; namespace: string;
  incarnation: string; backend: "sqlite" | "postgres"; published: number;
  workers: SimWorker[]; tasks: SimTask[]; assets: SimAsset[]; runs: SimRun[]; attempts: SimAttempt[]; mats: SimMat[];
  checks: SimCheck[]; holds: SimHold[]; consumptions: { asset: string; batches: string[]; attempt: SimAttempt }[];
  automations: SimAutomation[]; backfills: SimBackfill[];
  schemas: Record<string, { at: number; id: string; fields: [string, string][]; change?: string }[]>;
  observedEdges: { from: { type: string; id: string }; to: { type: string; id: string }; layer: "observed" | "attested" | "execution"; evidence: Record<string, unknown>; confidence: "verified" | "reported" }[];
}

export function rng(seed: number) {
  let s = seed | 0;
  const rnd = () => {
    s = (s + 0x6d2b79f5) | 0;
    let t = Math.imul(s ^ (s >>> 15), 1 | s);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
  return {
    rnd,
    between: (lo: number, hi: number) => lo + rnd() * (hi - lo),
    pick: <T>(a: T[]) => a[Math.floor(rnd() * a.length)],
    hex: (n: number) => Array.from({ length: n }, () => "0123456789abcdef"[Math.floor(rnd() * 16)]).join(""),
  };
}

const SEC = 1000, MIN = 60 * SEC, HOUR = 60 * MIN, DAY = 24 * HOUR;
const dayKey = (t: number) => new Date(t).toISOString().slice(0, 10);
const isoWeek = (t: number) => {
  const d = new Date(t);
  const target = new Date(Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate()));
  const dow = (target.getUTCDay() + 6) % 7;
  target.setUTCDate(target.getUTCDate() - dow + 3);
  const firstThursday = new Date(Date.UTC(target.getUTCFullYear(), 0, 4));
  const week = 1 + Math.round(((target.getTime() - firstThursday.getTime()) / DAY - 3 + ((firstThursday.getUTCDay() + 6) % 7)) / 7);
  return `${target.getUTCFullYear()}-W${String(week).padStart(2, "0")}`;
};

// ============================================================== demo profile
export function demoSim(): Sim {
  const R = rng(20261217);
  const { rnd, between, hex } = R;
  const CUT = Date.UTC(2026, 11, 17, 9, 40, 0);
  const START = CUT - 14 * DAY;
  const incarnation = "inc-7f3a" + hex(4);
  const mkWorker = (logical: string, pool: string, groups: string[], slots: number, cpus: number, memGiB: number, labels: string[], runtime: string, registered: number, admission: "admitting" | "draining", lastHeartbeat: number): SimWorker =>
    ({ incarnation: "wi-" + hex(8), logical, pool, groups, slots, host: logical + ".dc1", cpus, memGiB, labels, runtime, registered, admission, lastHeartbeat });
  const workers: SimWorker[] = [
    mkWorker("etl-01", "general", ["ingest", "transform"], 8, 16, 64, ["zone=a", "ssd"], "cpython 3.13.1", START - 30 * DAY, "admitting", CUT - 9 * SEC),
    mkWorker("etl-02", "general", ["ingest", "transform"], 8, 16, 64, ["zone=a"], "cpython 3.13.1", START - 30 * DAY, "admitting", CUT - 14 * SEC),
    mkWorker("etl-03", "general", ["transform"], 4, 8, 32, ["zone=b"], "cpython 3.13.1", START + 3 * DAY, "admitting", CUT - 21 * SEC),
    mkWorker("etl-04", "general", ["ingest"], 4, 8, 32, ["zone=b"], "cpython 3.13.0", START - 60 * DAY, "draining", CUT - 26 * HOUR),
    mkWorker("gpu-01", "ml", ["ml"], 1, 32, 256, ["gpu=a100", "zone=a"], "cpython 3.13.1", START - 30 * DAY, "admitting", CUT - 41 * MIN),
    mkWorker("ctl-01", "control", ["control"], 16, 4, 8, ["zone=a"], "cpython 3.13.1", START - 30 * DAY, "admitting", CUT - 5 * SEC),
  ];
  const drainedAt = CUT - 26 * HOUR;
  const tasks: SimTask[] = [
    { id: "extract_orders", group: "ingest", code: "pipelines/orders.py:42", revision: "r14", inputs: ["source.orders_db"], outputs: ["landing.orders_batches"], retries: 2, owner: "data-eng" },
    { id: "load_orders", group: "ingest", code: "pipelines/orders.py:88", revision: "r14", inputs: ["landing.orders_batches"], outputs: ["warehouse.orders"], retries: 0, protected: true, owner: "data-eng" },
    { id: "snapshot_customers", group: "ingest", code: "pipelines/customers.py:17", revision: "r6", inputs: ["source.crm_customers"], outputs: ["warehouse.customers_dim"], retries: 2, owner: "data-eng" },
    { id: "build_daily_sales", group: "transform", code: "models/sales.py:30", revision: "r22", inputs: ["warehouse.orders", "warehouse.customers_dim"], outputs: ["analytics.sales_daily"], retries: 2, owner: "analytics" },
    { id: "region_rollup", group: "transform", code: "models/sales.py:101", revision: "r22", inputs: ["analytics.sales_daily"], outputs: ["analytics.revenue_by_region"], retries: 1, owner: "analytics" },
    { id: "capture_events", group: "ingest", code: "pipelines/events.py:20", revision: "r31", inputs: ["source.event_stream"], outputs: ["landing.events_batches"], retries: 3, owner: "data-eng" },
    { id: "sessionize", group: "transform", code: "models/sessions.py:15", revision: "r12", inputs: ["landing.events_batches"], outputs: ["analytics.sessions"], retries: 2, owner: "analytics" },
    { id: "train_forecast", group: "ml", code: "ml/forecast.py:12", revision: "r9", inputs: ["analytics.sales_daily", "analytics.revenue_by_region", "analytics.sessions"], outputs: ["ml.demand_forecast"], retries: 1, owner: "ml-platform" },
    { id: "publish_dashboard", group: "transform", code: "reporting/publish.py:8", revision: "r3", inputs: ["analytics.revenue_by_region", "ml.demand_forecast"], outputs: ["bi.exec_dashboard"], retries: 3, owner: "analytics" },
  ];
  const taskById = Object.fromEntries(tasks.map(t => [t.id, t]));
  const REGIONS = ["amer", "emea", "apac"];
  const assets: SimAsset[] = [
    { key: "source.orders_db", kind: "observed_dataset", group: "sources", owner: "platform", desc: "Operational orders database (external). Observed via capture reads.", partitioning: null, tags: ["external", "postgres"] },
    { key: "source.crm_customers", kind: "observed_dataset", group: "sources", owner: "platform", desc: "CRM customer export, reported by OpenLineage events from the CRM sync job.", partitioning: null, tags: ["external", "openlineage"] },
    { key: "source.event_stream", kind: "observed_dataset", group: "sources", owner: "platform", desc: "Clickstream topic segments on object storage (external).", partitioning: null, tags: ["external", "s3"] },
    { key: "landing.events_batches", kind: "asset", group: "landing", owner: "data-eng", desc: "Accepted 15-minute clickstream microbatches (immutable segment manifests).", partitioning: [{ kind: "sparse", name: "microbatch" }], tags: ["s3", "microbatch"], producer: "capture_events" },
    { key: "analytics.sessions", kind: "asset", group: "analytics", owner: "analytics", desc: "Sessionized clickstream, merged incrementally from accepted microbatches.", partitioning: null, tags: ["incremental"], producer: "sessionize", checks: ["no_overlapping_sessions"] },
    { key: "landing.orders_batches", kind: "asset", group: "landing", owner: "data-eng", desc: "Immutable landing files, one sparse partition per accepted capture poll.", partitioning: [{ kind: "sparse", name: "poll batch" }], tags: ["s3", "parquet"], producer: "extract_orders" },
    { key: "warehouse.orders", kind: "asset", group: "warehouse", owner: "data-eng", desc: "Merged orders fact table. Unpartitioned; each load merges exact accepted batches.", partitioning: null, tags: ["merge", "protected"], producer: "load_orders" },
    { key: "warehouse.customers_dim", kind: "asset", group: "warehouse", owner: "data-eng", desc: "Customer dimension (type 1 snapshot).", partitioning: null, tags: ["snapshot"], producer: "snapshot_customers" },
    { key: "analytics.sales_daily", kind: "asset", group: "analytics", owner: "analytics", desc: "Daily sales by order date. Ordered: each day requires the previous day's success.", partitioning: [{ kind: "civil_day", name: "day" }], tags: ["daily", "ordered"], producer: "build_daily_sales", checks: ["row_count_positive", "no_null_customer_key", "fresh_within_26h"],
      structure: { revision: "r22", roles: { key: ["order_date", "region"], measure: ["orders", "revenue", "discount"], customer: ["customer_key"] }, bound: [
        { task: "region_rollup", parameter: "sales", uses: { group: ["key"], requires: ["measure"] }, origin: "python" },
        { task: "train_forecast", parameter: "history", uses: { order: ["key"], requires: ["customer", "measure"] }, origin: "yaml" },
        { task: "build_daily_sales", parameter: "target", uses: {}, origin: "none" },
      ] } },
    { key: "analytics.revenue_by_region", kind: "asset", group: "analytics", owner: "analytics", desc: "Revenue rollup, daily × region.", partitioning: [{ kind: "civil_day", name: "day" }, { kind: "static", name: "region", values: REGIONS }], tags: ["daily"], producer: "region_rollup", checks: ["sums_match_sales_daily"] },
    { key: "ml.demand_forecast", kind: "asset", group: "ml", owner: "ml-platform", desc: "Weekly demand forecast model and predictions.", partitioning: [{ kind: "iso_week", name: "week" }], tags: ["model"], producer: "train_forecast", checks: ["mape_below_12pct"] },
    { key: "bi.exec_dashboard", kind: "asset", group: "reporting", owner: "analytics", desc: "Executive dashboard extract pushed to the BI tool.", partitioning: null, tags: ["external-effect"], producer: "publish_dashboard" },
  ];
  const schemas: Sim["schemas"] = {
    "analytics.sales_daily": [
      { at: START - 40 * DAY, id: "sch-" + hex(6), fields: [["order_date", "date"], ["customer_key", "int64"], ["region", "string"], ["orders", "int64"], ["revenue", "decimal(18,2)"]] },
      { at: START + 6 * DAY, id: "sch-" + hex(6), fields: [["order_date", "date"], ["customer_key", "int64"], ["region", "string"], ["orders", "int64"], ["revenue", "decimal(18,2)"], ["discount", "decimal(18,2)"]], change: "+ discount" },
    ],
    "warehouse.orders": [
      { at: START - 90 * DAY, id: "sch-" + hex(6), fields: [["order_id", "int64"], ["customer_id", "int64"], ["placed_at", "timestamp"], ["status", "string"], ["total", "decimal(18,2)"]] },
    ],
  };

  const runs: SimRun[] = [], attempts: SimAttempt[] = [], mats: SimMat[] = [], checks: SimCheck[] = [], holds: SimHold[] = [];
  const consumptions: Sim["consumptions"] = [];
  let runSeq = 0, attemptSeq = 0;
  const eligible = (task: SimTask, at: number) => workers.filter(w => w.groups.includes(task.group) && w.registered <= at
    && !(w.admission === "draining" && at >= drainedAt) && !(w.logical === "gpu-01" && at >= w.lastHeartbeat));
  const place = (task: SimTask, at: number) => {
    const ws = eligible(task, at);
    if (!ws.length) return null;
    const total = ws.reduce((s, w) => s + w.slots, 0);
    let r = rnd() * total;
    for (const w of ws) { r -= w.slots; if (r <= 0) return w; }
    return ws[ws.length - 1];
  };
  interface AttemptOpts { worker?: SimWorker | null; number?: number; partition?: string | null; duration?: number; status?: string; error?: string | null; placement?: SimAttempt["placement"]; outcome?: string | null }
  const errorOf = (e: string | null | undefined) => e ? { class: e.split(":")[0], message: e } : null;
  function attempt(run: SimRun, task: SimTask, readyAt: number, o: AttemptOpts = {}): SimAttempt {
    const w = o.worker === undefined ? place(task, readyAt) : o.worker;
    const base = { id: "att-" + String(++attemptSeq).padStart(5, "0"), run: run.id, task: task.id, revision: task.revision, number: o.number ?? 1, ready: readyAt, partition: o.partition ?? null, outcome: o.outcome ?? null, placementRevision: null as string | null };
    let a: SimAttempt;
    if (!w) {
      a = { ...base, status: o.status ?? "queued", worker: null, claimed: null, started: null, finished: null, error: null, cpuMs: null, rss: null, placement: o.placement ?? null };
    } else {
      const hod = new Date(readyAt).getUTCHours();
      const contention = (hod === 2 || hod === 3) && rnd() < 0.5 ? between(15, 180) : rnd() < 0.05 ? between(10, 90) : 0;
      const claimed = readyAt + (between(0.4, 5) + contention) * SEC;
      const started = claimed + between(0.8, 3.5) * SEC;
      const dur = (o.duration ?? 10) * SEC;
      const status = o.status ?? "succeeded";
      const finished = status === "running" ? null : started + dur;
      a = { ...base, status, worker: w, claimed, started, finished, error: errorOf(o.error), placement: null,
        placementRevision: "pr-" + (task.group === "ml" ? 4 : 11),
        cpuMs: status === "running" ? null : Math.round(dur * between(0.4, 1.6)), rss: status === "running" ? null : Math.round(between(180, task.group === "ml" ? 9000 : 1400)) * 1048576 };
    }
    attempts.push(a);
    run.attempts.push(a);
    return a;
  }
  const newRun = (job: string, at: number, trigger: SimRun["trigger"], extra: Partial<SimRun> = {}): SimRun => {
    const r: SimRun = { id: "run-" + String(++runSeq).padStart(4, "0") + "-" + hex(4), job, created: at, trigger, partition: null, status: "succeeded", attempts: [], ...extra };
    runs.push(r);
    return r;
  };
  const materialize = (asset: string, a: SimAttempt, partition: string | null, extra: Partial<SimMat> = {}): SimMat => {
    const m: SimMat = { id: "materialization:sha256:" + hex(64), asset, partition, attempt: a, at: a.finished!, version: "v-" + hex(8), rows: null, bytes: null, dataChanged: true, ...extra };
    mats.push(m);
    return m;
  };
  const sched = (id: string) => ({ kind: "schedule", source: { type: "automation", id } });
  const sensor = (id: string) => ({ kind: "sensor", source: { type: "automation", id } });

  // Hourly ingest: extract_orders -> load_orders.
  let pending: string[] = [];
  for (let t = START + 5 * MIN; t < CUT; t += HOUR) {
    const r = newRun("orders_ingest", t, sched("orders_hourly"));
    const heldCase = Math.abs(t - (CUT - 5 * HOUR - 55 * MIN)) < HOUR / 2;
    const empty = !heldCase && rnd() < 0.18;
    const fail = !empty && rnd() < 0.03;
    let a1 = attempt(r, taskById.extract_orders, t + 2 * SEC, { duration: between(25, 70) * (1 + 0.3 * Math.sin(t / DAY * 6.28)), status: fail ? "failed" : t + 2 * MIN > CUT ? "running" : "succeeded", error: fail ? "ConnectionResetError: source closed connection" : null });
    if (fail) a1 = attempt(r, taskById.extract_orders, a1.finished! + 30 * SEC, { number: 2, duration: between(30, 60) });
    if (a1.status === "running") { r.status = "running"; continue; }
    const batch = "poll-" + new Date(t).toISOString().slice(0, 13) + "h";
    if (!empty) {
      const rows = Math.round(between(800, 5200));
      materialize("landing.orders_batches", a1, batch, { rows, bytes: rows * 212 });
      pending.push(batch);
    } else {
      a1.outcome = "completed_empty";
      mats.push({ id: "coverage:" + hex(16), asset: "landing.orders_batches", partition: batch, attempt: a1, at: a1.finished!, version: "", rows: 0, bytes: 0, dataChanged: false, empty: true });
    }
    if (!pending.length && !holds.some(h => h.state === "open")) {
      const a2 = attempt(r, taskById.load_orders, a1.finished! + SEC, { duration: between(4, 9) });
      a2.outcome = "no_op";
      continue;
    }
    if (heldCase) {
      const a2 = attempt(r, taskById.load_orders, a1.finished! + SEC, { duration: between(50, 90), status: "unknown_effects", error: "LeaseLost: worker lease lost during destination MERGE; effects uncertain" });
      r.status = "blocked";
      holds.push({ id: "hold-" + hex(6), asset: "warehouse.orders", task: "load_orders", run: r.id, attempt: a2, opened: a2.finished!,
        reason: "interrupted_protected_effect", summary: "Interrupted protected load (once-only policy). Destination MERGE outcome unknown.",
        batches: pending.slice(), state: "open", actions: ["reconcile_once", "repeat_once", "release_without_repeat"] });
      pending = [];
      continue;
    }
    if (holds.some(h => h.state === "open")) {
      attempt(r, taskById.load_orders, a1.finished! + SEC, { worker: null, status: "blocked", placement: { reason: "blocked_by_hold", summary: "warehouse.orders has an open recovery hold; protected loads wait for operator resolution." } });
      r.status = "blocked";
      continue;
    }
    const a2 = attempt(r, taskById.load_orders, a1.finished! + SEC, { duration: between(20, 55) + pending.length * 4 });
    materialize("warehouse.orders", a2, null, { rows: null });
    consumptions.push({ asset: "landing.orders_batches", batches: pending.slice(), attempt: a2 });
    pending = [];
  }

  // Clickstream microbatches every 15 minutes: capture_events -> sessionize.
  for (let t = START + 2 * MIN; t < CUT - 4 * MIN; t += 15 * MIN) {
    const r = newRun("events_microbatch", t, sensor("event_segments"));
    const hod = new Date(t).getUTCHours() + new Date(t).getUTCMinutes() / 60;
    const load = 0.55 + 0.45 * Math.max(0, Math.sin((hod - 6) / 24 * 2 * Math.PI));
    const running = t > CUT - 20 * MIN;
    const c = attempt(r, taskById.capture_events, t + SEC, { duration: between(15, 40) * (0.6 + load) });
    materialize("landing.events_batches", c, "mb-" + new Date(t).toISOString().slice(0, 16), { rows: Math.round(between(40000, 90000) * load), bytes: Math.round(between(4e6, 9e6) * load) });
    const fail = !running && rnd() < 0.015;
    let sz = attempt(r, taskById.sessionize, c.finished! + SEC, { duration: between(140, 260) * (0.5 + load), status: running ? "running" : fail ? "failed" : "succeeded", error: fail ? "TimeoutError: object store GET exceeded 30s for segment manifest" : null });
    if (fail) sz = attempt(r, taskById.sessionize, sz.finished! + 20 * SEC, { number: 2, duration: between(140, 260) * (0.5 + load) });
    if (!running) {
      const m = materialize("analytics.sessions", sz, null, { rows: Math.round(between(3000, 7000) * load) });
      checks.push({ asset: "analytics.sessions", check: "no_overlapping_sessions", partition: null, mat: m, at: sz.finished! + SEC, passed: true, severity: "error" });
    } else r.status = "running";
  }

  // Daily sales at 02:00 (ordered by day); regional rollups and dashboard.
  let failedDay: string | null = null;
  for (let d = 0; d < 14; d++) {
    const t = START + d * DAY + 2 * HOUR;
    if (t > CUT) break;
    const day = dayKey(t - DAY);
    const r = newRun("daily_sales", t, sched("sales_daily"), { partition: day });
    const snap = attempt(r, taskById.snapshot_customers, t + 3 * SEC, { duration: between(40, 75) });
    materialize("warehouse.customers_dim", snap, null, { rows: Math.round(between(51000, 52000)), dataChanged: rnd() < 0.7 });
    let b = attempt(r, taskById.build_daily_sales, snap.finished! + SEC, { duration: between(140, 260), partition: day, status: d === 9 ? "failed" : "succeeded", error: d === 9 ? "MemoryError: join exceeded worker memory limit (12 GiB)" : null });
    if (d === 9) b = attempt(r, taskById.build_daily_sales, b.finished! + MIN, { number: 2, duration: between(230, 300), partition: day });
    const mm = materialize("analytics.sales_daily", b, day, { rows: Math.round(between(2600, 4100)) });
    for (const c of ["row_count_positive", "no_null_customer_key", "fresh_within_26h"]) {
      const pass = !(c === "fresh_within_26h" && d === 9);
      checks.push({ asset: "analytics.sales_daily", check: c, partition: day, mat: mm, at: b.finished! + 2 * SEC, passed: pass, severity: c === "fresh_within_26h" ? "warn" : "error", detail: pass ? null : "Materialized 27h 10m after the previous partition" });
    }
    let regionFailed = false;
    let lastAt = b.finished!;
    for (const reg of REGIONS) {
      const p = day + "|" + reg;
      const rr = newRun("regional_revenue", b.finished! + SEC, sched("sales_daily"), { partition: p });
      const fail = d === 11 && reg === "emea";
      const a = attempt(rr, taskById.region_rollup, b.finished! + 2 * SEC, { duration: between(30, 80), partition: p, status: fail ? "failed" : "succeeded", error: fail ? "AssertionError: currency table missing EUR rate for " + day : null });
      if (fail) {
        regionFailed = true; failedDay = day;
        const a2 = attempt(rr, taskById.region_rollup, a.finished! + 45 * SEC, { number: 2, duration: between(10, 20), partition: p, status: "failed", error: "AssertionError: currency table missing EUR rate for " + day });
        rr.status = "failed";
        lastAt = Math.max(lastAt, a2.finished!);
        continue;
      }
      lastAt = Math.max(lastAt, a.finished!);
      const rm = materialize("analytics.revenue_by_region", a, p, { rows: Math.round(between(40, 90)) });
      checks.push({ asset: "analytics.revenue_by_region", check: "sums_match_sales_daily", partition: p, mat: rm, at: a.finished! + SEC, passed: true, severity: "error" });
    }
    const pr = newRun("dashboard_publish", lastAt + SEC, sched("sales_daily"), { partition: day });
    if (regionFailed) {
      attempt(pr, taskById.publish_dashboard, lastAt + 2 * SEC, { worker: null, status: "upstream_failed" });
      pr.status = "failed";
    } else {
      const pb = attempt(pr, taskById.publish_dashboard, lastAt + 2 * SEC, { duration: between(12, 30), status: d === 4 ? "failed" : "succeeded", error: d === 4 ? "HTTPError: 503 from BI upload endpoint" : null });
      let ok = pb;
      if (d === 4) ok = attempt(pr, taskById.publish_dashboard, pb.finished! + 30 * SEC, { number: 2, duration: between(12, 30) });
      materialize("bi.exec_dashboard", ok, null, {});
    }
  }

  // Backfill repairing the failed regional day, running at the cut.
  const backfills: SimBackfill[] = [];
  if (failedDay) {
    const t = CUT - 22 * MIN;
    const bf: SimBackfill = { id: "bf-" + hex(4), target: "analytics.revenue_by_region", partitions: REGIONS.map(r => failedDay + "|" + r), actor: "m.chen", created: t, runs: [] };
    backfills.push(bf);
    REGIONS.forEach((reg, i) => {
      const p = failedDay + "|" + reg;
      const r = newRun("regional_revenue", t + i * 2 * SEC, { kind: "backfill", source: { type: "backfill", id: bf.id }, actor: "m.chen" }, { partition: p, status: reg === "emea" ? "running" : "succeeded", backfill: bf.id });
      bf.runs.push(r.id);
      const a = attempt(r, taskById.region_rollup, t + 5 * SEC + i * 2 * SEC, { duration: between(30, 60), partition: p, status: reg === "emea" ? "running" : "succeeded" });
      if (a.status === "succeeded") materialize("analytics.revenue_by_region", a, p, { rows: Math.round(between(40, 90)) });
    });
  }

  // Weekly forecast (Mondays 04:00); the latest manual rerun is queued: gpu-01 is stale.
  for (let d = 0; d < 14; d++) {
    const t = START + d * DAY + 4 * HOUR;
    if (new Date(t).getUTCDay() !== 1 || t > CUT) continue;
    const r = newRun("weekly_forecast", t, sched("forecast_weekly"), { partition: isoWeek(t) });
    const a = attempt(r, taskById.train_forecast, t + 4 * SEC, { duration: between(1500, 2400), partition: isoWeek(t) });
    const m = materialize("ml.demand_forecast", a, isoWeek(t), {});
    checks.push({ asset: "ml.demand_forecast", check: "mape_below_12pct", partition: isoWeek(t), mat: m, at: a.finished! + 3 * SEC, passed: true, severity: "error", value: (8 + rnd() * 3).toFixed(1) + "%" });
  }
  {
    const t = CUT - 35 * MIN;
    const r = newRun("weekly_forecast", t, { kind: "manual", actor: "m.chen" }, { partition: isoWeek(CUT), status: "queued" });
    const byName = Object.fromEntries(workers.map(w => [w.logical, w]));
    attempt(r, taskById.train_forecast, t + 4 * SEC, { worker: null, partition: isoWeek(CUT), placement: {
      reason: "no_eligible_capacity",
      summary: "Queued 35m. 1 worker is eligible by policy (group ml): gpu-01, last heartbeat 41m before the cut. No other worker supports group ml.",
      candidates: [
        { worker: byName["gpu-01"], eligible: true, reason: "heartbeat_stale", summary: "Eligible: group ml, gpu=a100. Heartbeat stale (41m); not claiming." },
        { worker: byName["etl-01"], eligible: false, reason: "group_not_in_profile", summary: "Task group ml not in worker profile (ingest, transform)." },
        { worker: byName["etl-02"], eligible: false, reason: "group_not_in_profile", summary: "Task group ml not in worker profile (ingest, transform)." },
        { worker: byName["etl-03"], eligible: false, reason: "group_not_in_profile", summary: "Task group ml not in worker profile (transform)." },
        { worker: byName["etl-04"], eligible: false, reason: "draining", summary: "Draining since 26h before the cut; admits no new work." },
        { worker: byName["ctl-01"], eligible: false, reason: "group_not_in_profile", summary: "Control pool: sensors, schedules and maintenance only." },
      ] } });
  }
  for (const r of runs) if (r.attempts.some(a => a.status === "running")) r.status = "running";

  const automations: SimAutomation[] = [
    { id: "orders_hourly", kind: "schedule", target: { type: "job", id: "orders_ingest" }, spec: "5 * * * *", last: CUT - 35 * MIN, next: CUT + 25 * MIN, enabled: true },
    { id: "sales_daily", kind: "schedule", target: { type: "job", id: "daily_sales" }, spec: "0 2 * * *", last: CUT - 7 * HOUR - 40 * MIN, next: CUT + 16 * HOUR + 20 * MIN, enabled: true },
    { id: "forecast_weekly", kind: "schedule", target: { type: "job", id: "weekly_forecast" }, spec: "0 4 * * MON", last: CUT - 5 * HOUR - 40 * MIN, next: CUT + 6 * DAY + 18 * HOUR, enabled: true },
    { id: "event_segments", kind: "sensor", target: { type: "job", id: "events_microbatch" }, spec: "every 1m", last: CUT - 40 * SEC, next: null, enabled: true, note: "Requests a microbatch per closed 15-minute segment window" },
    { id: "crm_export_sensor", kind: "sensor", target: { type: "task", id: "snapshot_customers" }, spec: "every 5m", last: CUT - 3 * MIN, next: null, enabled: false, note: "Waits for the CRM export manifest" },
  ];
  const observedEdges: Sim["observedEdges"] = [
    { from: { type: "asset", id: "source.crm_customers" }, to: { type: "task", id: "snapshot_customers" }, layer: "observed", evidence: { kind: "openlineage_event", job: "crm-sync", event_type: "COMPLETE" }, confidence: "reported" },
    { from: { type: "asset", id: "source.orders_db" }, to: { type: "task", id: "extract_orders" }, layer: "execution", evidence: { kind: "capture_cursor" }, confidence: "verified" },
  ];
  return { profile: "demo", cut: CUT, start: START, generation: "native-" + hex(32), previousGeneration: "native-" + hex(32), namespace: "acme-data", incarnation,
    backend: "postgres", published: CUT + 94 * SEC, workers, tasks, assets, runs, attempts, mats, checks, holds, consumptions, automations, backfills, schemas, observedEdges };
}

// ============================================================= large profile
export interface LargeOptions { assets: number; tasks: number; workers: number; runs: number; attemptsPerRun: number; longPartitions: number }
export const LARGE: LargeOptions = { assets: 5000, tasks: 2000, workers: 200, runs: 100000, attemptsPerRun: 10, longPartitions: 10000 };

export function largeSim(opt: LargeOptions = LARGE): Sim {
  const R = rng(4242);
  const { rnd, between, hex } = R;
  const CUT = Date.UTC(2026, 11, 17, 9, 40, 0);
  const START = CUT - 14 * DAY;
  const groups = Array.from({ length: 40 }, (_, i) => "g" + String(i).padStart(2, "0"));
  const workers: SimWorker[] = Array.from({ length: opt.workers }, (_, i) => ({
    incarnation: "wi-" + hex(8), logical: "node-" + String(i + 1).padStart(3, "0"), pool: i % 10 === 0 ? "ml" : "general",
    groups: [groups[i % groups.length], groups[(i * 7 + 3) % groups.length], groups[(i * 13 + 5) % groups.length]],
    slots: 4 + (i % 4) * 4, host: "node-" + String(i + 1).padStart(3, "0") + ".dc" + (1 + (i % 3)), cpus: 16, memGiB: 64,
    labels: ["zone=" + "abc"[i % 3]], runtime: "cpython 3.13.1", registered: START - 30 * DAY,
    lastHeartbeat: i % 50 === 7 ? CUT - 40 * MIN : CUT - Math.floor(between(2, 25)) * SEC, admission: i % 61 === 3 ? "draining" : "admitting",
  }));
  const assetKeys: string[] = [];
  const assets: SimAsset[] = [];
  const tasks: SimTask[] = [];
  const perTask = Math.max(1, Math.floor(opt.assets / opt.tasks));
  for (let t = 0; t < opt.tasks; t++) {
    const group = groups[t % groups.length];
    const outputs: string[] = [];
    for (let k = 0; k < perTask + (t < opt.assets - perTask * opt.tasks ? 1 : 0); k++) {
      const key = `${group}.table_${String(t).padStart(4, "0")}_${k}`;
      outputs.push(key);
      assetKeys.push(key);
      const daily = (t + k) % 3 === 0;
      assets.push({ key, kind: "asset", group, owner: "team-" + (t % 25), desc: `Synthetic table ${key} for scale testing.`, partitioning: daily ? [{ kind: "civil_day", name: "day" }] : null, tags: ["synthetic", "tier" + (t % 3)], producer: "task_" + String(t).padStart(4, "0"), checks: t % 5 === 0 ? ["row_count_positive"] : [] });
    }
    const inputs: string[] = [];
    if (t > 0) for (let n = 0; n < 1 + (t % 3); n++) inputs.push(assetKeys[Math.floor(rnd() * (assetKeys.length - outputs.length))]);
    tasks.push({ id: "task_" + String(t).padStart(4, "0"), group, owner: "team-" + (t % 25), code: `jobs/j${t % 200}.py:${10 + (t % 90)}`, revision: "r" + (1 + (t % 30)), inputs: [...new Set(inputs)], outputs, retries: 2 });
  }
  // One asset with a long daily history (beta: 10,000 partitions per asset).
  const longAsset = assets[0];
  longAsset.partitioning = [{ kind: "civil_day", name: "day" }];
  const jobs = Array.from({ length: 200 }, (_, j) => ({ name: "job_" + String(j).padStart(3, "0"), tasks: Array.from({ length: opt.attemptsPerRun }, (_, k) => tasks[(j * opt.attemptsPerRun + k) % tasks.length]) }));
  const runs: SimRun[] = [], attempts: SimAttempt[] = [], mats: SimMat[] = [];
  const taskById = new Map(tasks.map(x => [x.id, x]));
  const span = CUT - START;
  let seq = 0;
  for (let i = 0; i < opt.runs; i++) {
    const job = jobs[i % jobs.length];
    const created = START + Math.floor((i / opt.runs) * span);
    const run: SimRun = { id: "run-" + String(i).padStart(6, "0"), job: job.name, trigger: { kind: "schedule", source: { type: "automation", id: job.name + "_schedule" } }, partition: null, created, status: "succeeded", attempts: [] };
    let t = created;
    for (const task of job.tasks) {
      const w = workers[(i * 31 + seq) % workers.length];
      const failed = rnd() < 0.01;
      const running = created > CUT - 10 * MIN;
      const claimed = t + between(0.2, 4) * SEC, started = claimed + between(0.5, 2) * SEC, dur = between(5, 120) * SEC;
      const a: SimAttempt = { id: "att-" + String(seq++).padStart(8, "0"), run: run.id, task: task.id, revision: task.revision, partition: null, number: 1,
        status: running ? "running" : failed ? "failed" : "succeeded", worker: w, ready: t, claimed, started, finished: running ? null : started + dur,
        error: failed ? { class: "RuntimeError", message: "synthetic failure" } : null, cpuMs: null, rss: null, outcome: null, placement: null, placementRevision: "pr-1" };
      attempts.push(a); run.attempts.push(a);
      if (failed) run.status = "failed";
      if (running) run.status = "running";
      t = (a.finished ?? CUT) + SEC;
    }
    const last = run.attempts[run.attempts.length - 1];
    if (last.status === "succeeded") {
      const task = taskById.get(last.task)!;
      mats.push({ id: "materialization:sha256:" + hex(64), asset: task.outputs[0], partition: null, attempt: last, at: last.finished!, version: "v-" + hex(8), rows: Math.floor(between(1, 1e6)), bytes: null, dataChanged: true });
    }
    runs.push(run);
  }
  // Long daily history for one asset (no attempts are needed to list partitions).
  const filler: SimAttempt = attempts[0];
  for (let d = 0; d < opt.longPartitions; d++) {
    const at = CUT - (opt.longPartitions - d) * DAY;
    mats.push({ id: "materialization:sha256:" + hex(64), asset: longAsset.key, partition: dayKey(at), attempt: filler, at, version: "v-" + hex(8), rows: null, bytes: null, dataChanged: true });
  }
  return { profile: "large", cut: CUT, start: START, generation: "native-" + hex(32), previousGeneration: "native-" + hex(32), namespace: "scale", incarnation: "inc-" + hex(8),
    backend: "postgres", published: CUT + 60 * SEC, workers, tasks, assets, runs, attempts, mats, checks: [], holds: [], consumptions: [],
    automations: jobs.slice(0, 50).map(j => ({ id: j.name + "_schedule", kind: "schedule" as const, target: { type: "job", id: j.name }, spec: "*/10 * * * *", last: CUT - 4 * MIN, next: CUT + 6 * MIN, enabled: true })),
    backfills: [], schemas: {}, observedEdges: [] };
}
