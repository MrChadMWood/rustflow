// Project a simulated deployment (tools/sim.ts) into a rustflow.read/2 export.
// This mirrors what the native projector is expected to emit for the full
// beta contract (docs/formats/read-model-v2.md); fields RustFlow does not
// record today are produced here so the UI can be exercised against the
// whole contract. Real exports are tested separately.
import { ExportWriter, iso, type ContentRef } from "./export-writer.ts";
import type { Sim, SimAttempt, SimMat } from "./sim.ts";
import { createHash } from "node:crypto";

/** A schedule request's key: the tick as `YYYYMMDDTHHMMSSZ`. */
const tickKey = (ms: number) => new Date(ms).toISOString().replace(/[-:]/g, "").replace(/\.\d{3}/, "");

type J = Record<string, unknown>;
const digest = (s: string) => "sha256:" + createHash("sha256").update(s).digest("hex");

export interface ProjectOptions { lean?: boolean; pageRows?: number; relationRows?: number; shardRows?: number }

export function project(sim: Sim, dir: string, opt: ProjectOptions = {}) {
  const w = new ExportWriter(dir, sim.generation);
  const PAGE = opt.pageRows ?? 100, REL = opt.relationRows ?? 200, SHARD = opt.shardRows ?? 64;
  const inc = sim.incarnation;
  const dep = { type: "deployment", id: inc };
  const runRef = (id: string) => ({ type: "run", id, deployment: inc });
  const attRef = (id: string) => ({ type: "attempt", id, deployment: inc });
  const workerRef = (id: string) => ({ type: "worker", id, deployment: inc });
  const taskRef = (id: string) => ({ type: "task", id });
  const assetRef = (id: string) => ({ type: "asset", id });
  const invRef = (a: { run: string; revision: string; task: string; partition: string | null }) =>
    ({ type: "invocation", deployment: inc, run: a.run, revision: a.revision, task: invTask(a) });
  // A partitioned invocation is a distinct native invocation; its native task
  // name carries no partition here, so the fixture keeps one invocation per
  // (run, revision, task) and runs are per partition (see sim.ts).
  const invTask = (a: { task: string }) => a.task;
  const collections: Record<string, { first: ContentRef; total: number }> = {};
  const index: Record<string, { key: string; ref: J; resource: ContentRef }[]> = {};
  const addIndex = (c: string, key: string, ref: J, resource: ContentRef) => (index[c] ??= []).push({ key, ref, resource });
  const taskById = new Map(sim.tasks.map(t => [t.id, t]));
  // A task's code: `file:line` in its source bundle, as an engine export states it.
  const taskCode = (t: { id: string; code: string; revision: string }) => {
    const [file, line] = t.code.split(":");
    const module = file.replace(/\.py$/, "").replaceAll("/", ".");
    return { ref: t.code, revision: t.revision, kind: "python-bundle/1", module, function: t.id, file, line: Number(line), bundle: digest("bundle:" + file) };
  };
  const humanizeId = (id: string) => id.charAt(0).toUpperCase() + id.slice(1).replaceAll("_", " ");

  // ------------------------------------------------------------------ attempts
  const attemptJson = (a: SimAttempt): J => ({
    type: "attempt", id: a.id, deployment: dep, invocation: invRef(a), number: a.number, status: a.status,
    accepted: ["succeeded", "failed"].includes(a.status) && a.finished != null ? true : a.status === "unknown_effects" ? false : null,
    outcome: a.outcome, worker: a.worker ? workerRef(a.worker.incarnation) : null, placement_revision: a.placementRevision,
    ready_at: iso(a.ready), claimed_at: iso(a.claimed), started_at: iso(a.started), finished_at: iso(a.finished),
    queue_wait_ms: a.claimed != null ? Math.round(a.claimed - a.ready) : null,
    duration_ms: a.started != null && a.finished != null ? Math.round(a.finished - a.started) : null,
    error: a.error,
    ...(opt.lean ? {} : { resources: a.cpuMs != null ? { cpu_ms: a.cpuMs, peak_rss_bytes: a.rss } : null }),
    placement: a.placement ? {
      reason: a.placement.reason, summary: a.placement.summary, as_of: iso(sim.cut),
      candidates: (a.placement.candidates ?? []).map(c => ({ worker: workerRef(c.worker.incarnation), eligible: c.eligible, reason: c.reason, summary: c.summary })),
    } : null,
  });
  const attemptRows = new Map<SimAttempt, J>();
  for (const a of sim.attempts) attemptRows.set(a, attemptJson(a));
  const byNewest = (x: SimAttempt, y: SimAttempt) => y.ready - x.ready;

  // ------------------------------------------------------- materializations
  const matJson = (m: SimMat): J => m.empty ? {
    type: "coverage", id: m.id, asset: assetRef(m.asset), partition_key: m.partition, outcome: "completed_empty",
    run: runRef(m.attempt.run), producer: invRef(m.attempt), attempt: attRef(m.attempt.id), accepted_at: iso(m.at),
  } : {
    type: "materialization", id: m.id, asset: assetRef(m.asset), partition_key: m.partition, version: m.version,
    data_changed: m.dataChanged, producer: invRef(m.attempt), run: runRef(m.attempt.run), attempt: attRef(m.attempt.id),
    accepted_at: iso(m.at), metadata: m.rows == null && m.bytes == null ? null : { rows: m.rows, bytes: m.bytes },
  };
  const realMats = sim.mats.filter(m => !m.empty).sort((a, b) => b.at - a.at);
  const coverageRecs = sim.mats.filter(m => m.empty).sort((a, b) => b.at - a.at);
  const matsByAsset = new Map<string, SimMat[]>();
  for (const m of sim.mats) (matsByAsset.get(m.asset) ?? matsByAsset.set(m.asset, []).get(m.asset)!).push(m);

  // ------------------------------------------------------------------ checks
  const checkRows = sim.checks.map((c, i) => ({
    type: "check_result", id: "check:" + String(i + 1).padStart(6, "0"), asset: assetRef(c.asset), check: c.check, partition_key: c.partition,
    materialization: { type: "materialization", id: c.mat.id }, outcome: c.passed ? "passed" : "failed", severity: c.severity,
    evaluated_at: iso(c.at), value: c.value ?? null, detail: c.detail ?? null,
  })).sort((a, b) => (b.evaluated_at! < a.evaluated_at! ? -1 : 1));

  // ----------------------------------------------------------- partitions
  const openHolds = sim.holds.filter(h => h.state === "open");
  const consumed = new Set(sim.consumptions.flatMap(c => c.batches.map(b => c.asset + "\u0000" + b)));
  const heldInputs = new Set(openHolds.flatMap(h => h.batches.map(b => "landing.orders_batches\u0000" + b)));
  const partitionRows = (assetKey: string): J[] => {
    const asset = sim.assets.find(a => a.key === assetKey)!;
    if (!asset.partitioning) return [];
    const rows = new Map<string, J>();
    for (const a of sim.attempts) {
      if (a.task !== asset.producer || !a.partition) continue;
      const cur = rows.get(a.partition);
      if (cur && cur.state === "materialized") continue;
      if (["failed", "running", "queued", "blocked"].includes(a.status))
        rows.set(a.partition, { type: "partition", asset: assetRef(assetKey), key: a.partition, state: a.status === "blocked" ? "held" : a.status, latest: null, attempt: attRef(a.id), accepted_at: null, consumption: null });
    }
    for (const m of (matsByAsset.get(assetKey) ?? []).slice().sort((x, y) => x.at - y.at)) {
      if (!m.partition) continue;
      const consumption = assetKey === "landing.orders_batches" && !m.empty
        ? consumed.has(assetKey + "\u0000" + m.partition) ? "confirmed" : heldInputs.has(assetKey + "\u0000" + m.partition) ? "held" : "pending"
        : null;
      rows.set(m.partition, { type: "partition", asset: assetRef(assetKey), key: m.partition, state: m.empty ? "completed_empty" : "materialized",
        latest: { type: m.empty ? "coverage" : "materialization", id: m.id }, attempt: attRef(m.attempt.id), accepted_at: iso(m.at), consumption });
    }
    return [...rows.values()].sort((x, y) => ((x.key as string) < (y.key as string) ? 1 : -1)); // newest first
  };

  // ----------------------------------------------------------------- assets
  const assetStatus: J[] = [];
  const assetRows: J[] = [];
  for (const a of sim.assets) {
    const mats = (matsByAsset.get(a.key) ?? []).filter(m => !m.empty).sort((x, y) => y.at - x.at);
    const parts = partitionRows(a.key);
    const myChecks = checkRows.filter(c => (c.asset as J).id === a.key);
    const consumers = sim.tasks.filter(t => t.inputs.includes(a.key)).map(t => taskRef(t.id));
    const covs = coverageRecs.filter(m => m.asset === a.key);
    const subject = assetRef(a.key);
    const links: J = {
      materializations: w.relation(subject, "materializations", mats.map(matJson), REL),
      coverage_records: w.relation(subject, "coverage_records", covs.map(matJson), REL),
      partitions: w.relation(subject, "partitions", parts, REL),
      check_results: w.relation(subject, "check_results", myChecks, REL),
      schema_history: w.relation(subject, "schema_history", (sim.schemas[a.key] ?? []).slice().reverse().map(s => ({ type: "schema_observation", id: s.id, observed_at: iso(s.at), fields: s.fields.map(([name, type]) => ({ name, type })), provenance: s.change ? "change: " + s.change : null })), REL),
    };
    const data: J = {
      type: "asset", id: a.key, key: a.key, kind: a.kind, group: a.group, owners: [a.owner], tags: a.tags, description: a.desc,
      partitioning: a.partitioning ? { dimensions: a.partitioning.map(d => ({ name: d.name, kind: d.kind, timezone: d.kind === "civil_day" ? "UTC" : null, values: d.values ?? null })) } : null,
      producer: a.producer ? taskRef(a.producer) : null, consumers, checks: a.checks ?? [],
      latest_materialization: mats[0] ? { type: "materialization", id: mats[0].id } : null,
      lineage_source: a.kind === "observed_dataset" ? (a.tags.includes("openlineage") ? "openlineage_import" : "capture_observation") : "declared",
      code: a.producer ? { ref: taskById.get(a.producer)!.code, revision: taskById.get(a.producer)!.revision } : null,
      links,
    };
    // What the asset's declaration says it is and who owns it (since 2.3).
    if (a.kind === "asset" && a.producer) data.declared = {
      origin: "declared", deployment: dep, revision: taskById.get(a.producer)!.revision,
      ...(a.desc ? { description: a.desc } : {}), owners: [{ name: a.owner, type: "MAINTAINER" }],
      ...(a.tags.length ? { tags: a.tags.map(key => ({ key })) } : {}),
    };
    if (a.structure) data.structure = [{ deployment: dep, revision: a.structure.revision, roles: a.structure.roles,
      bound: a.structure.bound.map(b => ({ task: taskRef(b.task), parameter: b.parameter, uses: b.uses, uses_origin: b.origin })) }];
    assetRows.push(data);
    addIndex("assets", a.key, subject, w.resource(data));
    // D10 health: worst signal, with the contributing reason.
    const hold = openHolds.find(h => h.asset === a.key);
    const failedPart = parts.find(p => p.state === "failed");
    const latestByCheck = new Map<string, J>();
    for (const c of myChecks) if (!latestByCheck.has(c.check)) latestByCheck.set(c.check, c);
    const failErr = [...latestByCheck.values()].find(c => c.outcome === "failed" && c.severity === "error");
    const running = parts.find(p => p.state === "running");
    const failWarn = [...latestByCheck.values()].find(c => c.outcome === "failed" && c.severity === "warn");
    const [health, reason] = a.kind === "observed_dataset" ? ["observed", { code: "observed_dataset", summary: null, ref: null }]
      : hold ? ["held", { code: "open_recovery_hold", summary: hold.summary, ref: { type: "recovery_hold", id: hold.id } }]
      : failedPart ? ["failed", { code: "failed_partition", summary: `Partition ${failedPart.key} failed`, ref: failedPart.attempt }]
      : failErr ? ["check_failed", { code: "failing_error_check", summary: `${failErr.check} failed`, ref: { type: "check_result", id: failErr.id } }]
      : running ? ["running", { code: "materializing", summary: `Partition ${running.key} is running`, ref: running.attempt }]
      : failWarn ? ["check_warning", { code: "failing_warn_check", summary: `${failWarn.check} warned`, ref: { type: "check_result", id: failWarn.id } }]
      : ["healthy", { code: "no_failing_signal", summary: null, ref: null }];
    const counts: Record<string, number> = {};
    for (const p of parts) counts[p.state as string] = (counts[p.state as string] ?? 0) + 1;
    assetStatus.push({
      asset: subject, health, reason, kind: a.kind, group: a.group, owners: [a.owner], tags: a.tags, description: a.desc,
      partitioned: !!a.partitioning, producer: a.producer ? taskRef(a.producer) : null,
      latest_accepted_at: mats[0] ? iso(mats[0].at) : null, latest_partition_key: mats[0]?.partition ?? null,
      recent_partitions: a.partitioning ? parts.slice(0, 28).map(p => ({ key: p.key, state: p.state })) : null,
      partition_counts: a.partitioning ? counts : null,
      checks: { passed: [...latestByCheck.values()].filter(c => c.outcome === "passed").length, failed: [...latestByCheck.values()].filter(c => c.outcome === "failed" && c.severity === "error").length, warned: [...latestByCheck.values()].filter(c => c.outcome === "failed" && c.severity === "warn").length, total: latestByCheck.size },
    });
  }

  // ------------------------------------------------------------------ tasks
  w.boundary();
  const attemptsByTask = new Map<string, SimAttempt[]>();
  for (const a of sim.attempts) (attemptsByTask.get(a.task) ?? attemptsByTask.set(a.task, []).get(a.task)!).push(a);
  const taskRows = sim.tasks.map(t => {
    const atts = (attemptsByTask.get(t.id) ?? []).slice().sort(byNewest);
    const data = {
      type: "task", id: t.id, group: t.group, owners: [t.owner], code: taskCode(t),
      description: `${humanizeId(t.id)}: reads ${t.inputs.join(", ") || "nothing"} and writes ${t.outputs.join(", ")}.`,
      retry_policy: t.retries ? { max_retries: t.retries, delay_ms: 30_000, backoff: "exponential", max_delay_ms: 600_000, jitter_permille: 0, retry_on: "any" } : { max_retries: 0 },
      recovery: t.protected ? "once_only_manual" : "automatic",
      inputs: t.inputs.flatMap(key => { const p = sim.assets.find(a => a.key === key)?.producer; return p ? [{ parameter: key.split(".").pop(), task: taskRef(p), slot: "return", optional: false }] : []; }),
      outputs: [{ slot: "return", required: true, codec: "default/1" }],
      roles: [], placement_selector: { task_group: t.group },
      links: { attempts: w.relation(taskRef(t.id), "attempts", atts.map(a => attemptRows.get(a)), REL) },
    };
    addIndex("tasks", t.id, taskRef(t.id), w.resource(data));
    return data;
  });

  // --------------------------------------------------- runs and invocations
  w.boundary();
  const runRows: J[] = [];
  const runsNewest = sim.runs.slice().sort((a, b) => b.created - a.created);
  const matsByAttempt = new Map<SimAttempt, SimMat[]>();
  for (const m of sim.mats) (matsByAttempt.get(m.attempt) ?? matsByAttempt.set(m.attempt, []).get(m.attempt)!).push(m);
  for (const r of runsNewest) {
    const rref = runRef(r.id);
    const atts = r.attempts;
    const invs = new Map<string, SimAttempt[]>();
    for (const a of atts) (invs.get(a.task) ?? invs.set(a.task, []).get(a.task)!).push(a);
    const invRefs: J[] = [];
    if (!opt.lean) {
      const inputsOf = new Map<string, J[]>();
      for (const [, tries] of invs) {
        const last = tries[tries.length - 1];
        const t = taskById.get(last.task)!;
        inputsOf.set(last.task, t.inputs.flatMap(k => {
          const producer = sim.tasks.find(x => x.outputs.includes(k));
          const up = producer && atts.find(a => a.task === producer.id);
          return up ? [{ type: "lineage_edge", id: "lineage_edge:" + digest(`${r.id}|${up.task}|${last.task}|${k}`).slice(7, 39), deployment: dep, from: invRef(up), to: invRef(last), layer: "execution", evidence: { kind: "data_input", parameter: k.split(".").pop() }, confidence: "verified" }] : [];
        }));
      }
      for (const [, tries] of invs) {
        const last = tries[tries.length - 1];
        const iref = invRef(last);
        const inputs = inputsOf.get(last.task)!;
        // Since 2.1: the edges out of this invocation (its impact).
        const consumers = [...inputsOf.values()].flat().filter(e => (e.from as J).task === last.task);
        const data: J = {
          type: "invocation", deployment: dep, run: rref, revision: last.revision, task: last.task, partition_key: last.partition, status: last.status,
          epoch: tries.length, accepted_attempt: last.status === "succeeded" || last.status === "failed" ? attRef(last.id) : null,
          commit: last.status === "succeeded" ? "commit-" + last.id : null, outcome_digest: last.finished ? digest(last.id) : null,
          input_route: "ordinary_inputs",
          outputs: last.status === "succeeded" ? [{ slot: "return", bytes: 512 + (parseInt(digest(last.id).slice(7, 13), 16) % 4_000_000),
            version: digest(last.id + ":return").slice(7, 39), codec: "default/1", representation: "inline", format: "arrow/1" }] : [],
          links: {
            attempts: w.relation(iref, "attempts", tries.map(a => attemptRows.get(a)), REL),
            inputs: w.relation(iref, "inputs", inputs, REL),
            consumers: w.relation(iref, "consumers", consumers, REL),
            materializations: w.relation(iref, "materializations", tries.flatMap(a => (matsByAttempt.get(a) ?? []).map(matJson)), REL),
          },
        };
        // Invocations are rows of their run's invocations relation (no
        // top-level collection or index): they share the run's pack.
        invRefs.push(data);
      }
    }
    const started = atts.map(a => a.started ?? a.ready);
    const finished = atts.map(a => a.finished);
    const done = !["running", "queued", "blocked"].includes(r.status) && finished.every(f => f != null);
    const startedAt = started.length ? Math.min(...started) : null;
    const finishedAt = done && finished.length ? Math.max(...(finished as number[])) : null;
    const data: J = {
      type: "run", id: r.id, deployment: dep, job: r.job, trigger: { kind: r.trigger.kind, source: r.trigger.source ?? null, actor: r.trigger.actor ?? null, ...(r.trigger.kind === "schedule" && !opt.lean ? { key: tickKey(r.created), scheduled_at: iso(r.created) } : {}) },
      partition_key: r.partition, status: r.status, coverage: "complete", created_at: iso(r.created), started_at: iso(startedAt), finished_at: iso(finishedAt),
      duration_ms: startedAt != null && finishedAt != null ? Math.round(finishedAt - startedAt) : null,
      counts: { invocations: invs.size, attempts: atts.length, failed: [...invs.values()].filter(t => ["failed", "upstream_failed"].includes(t[t.length - 1].status)).length, retried: [...invs.values()].filter(t => t.length > 1).length, workers: new Set(atts.map(a => a.worker?.incarnation).filter(Boolean)).size },
      links: {
        attempts: w.relation(rref, "attempts", atts.map(a => attemptRows.get(a)), REL),
        ...(opt.lean ? {} : { invocations: w.relation(rref, "invocations", invRefs, REL) }),
      },
    };
    addIndex("runs", r.id, rref, w.resource(data));
    runRows.push(data);
  }

  // ---------------------------------------------------------------- workers
  w.boundary();
  const attemptsByWorker = new Map<string, SimAttempt[]>();
  for (const a of sim.attempts) if (a.worker) (attemptsByWorker.get(a.worker.incarnation) ?? attemptsByWorker.set(a.worker.incarnation, []).get(a.worker.incarnation)!).push(a);
  const workerRows = sim.workers.map(x => {
    const data = {
      type: "worker", id: x.incarnation, deployment: dep, logical_id: x.logical, pools: [x.pool], task_groups: x.groups, labels: x.labels,
      runtime: { implementation: "cpython", description: x.runtime }, admission: x.admission, registered_at: iso(x.registered),
      last_heartbeat_at: iso(x.lastHeartbeat), host: { name: x.host, cpus: x.cpus, memory_bytes: x.memGiB * 1073741824 }, capacity: { slots: x.slots },
      links: { attempts: w.relation(workerRef(x.incarnation), "attempts", (attemptsByWorker.get(x.incarnation) ?? []).slice().sort(byNewest).map(a => attemptRows.get(a)), REL) },
    };
    addIndex("workers", x.incarnation, workerRef(x.incarnation), w.resource(data));
    return data;
  });

  // ------------------------------------------------- holds and automation
  const holdRows = sim.holds.map(h => {
    const data = {
      type: "recovery_hold", id: h.id, state: h.state, scope: { asset: assetRef(h.asset), partition_key: null, resource: null },
      task: taskRef(h.task), run: runRef(h.run), invocation: invRef(h.attempt), attempt: attRef(h.attempt.id), opened_at: iso(h.opened), reason: h.reason, summary: h.summary,
      pending_inputs: h.batches.map(b => ({ asset: assetRef("landing.orders_batches"), partition_key: b })), resolutions: h.actions, history: [],
    };
    addIndex("recovery_holds", h.id, { type: "recovery_hold", id: h.id }, w.resource(data));
    return data;
  });
  const evalRows: J[] = [];
  const automationRows = sim.automations.map(a => {
    const aref = { type: "automation", id: a.id };
    const evals: J[] = [];
    const recent = runsNewest.filter(r => (r.trigger.source as J | null | undefined)?.id === a.id).slice(0, 20);
    for (const r of recent) evals.push({ type: "automation_evaluation", id: `eval:${a.id}:${r.id}`, automation: aref, evaluated_at: iso(r.created), result: "requested", skip_reason: null, requests: [runRef(r.id)] });
    if (a.kind === "sensor" && !opt.lean) for (let k = 1; k <= 3; k++) evals.push({ type: "automation_evaluation", id: `eval:${a.id}:skip${k}`, automation: aref, evaluated_at: iso(a.last - k * 60000), result: "skipped", skip_reason: "no new segment window closed", requests: [] });
    evalRows.push(...evals);
    // An engine automation's state, definition and requests (AU-08): the
    // recent runs it started, keyed by their tick.
    const engine = opt.lean ? {} : {
      state: a.enabled ? "active" : "paused", managed_by: "project:demo", last_result: recent.length ? "requested" : "no_action",
      definition: a.kind === "schedule" ? { cron: a.spec, timezone: "UTC", "catchup.mode": "latest" } : { watch: a.spec },
      explanation: { requested: recent.length, after: iso(a.last) },
      evaluations: evals.length, requests: recent.slice(0, 10).map(r => ({ key: tickKey(r.created), state: "dispatched", reason: null, run: runRef(r.id), outcome: r.status === "succeeded" ? "succeeded" : null })),
      request_counts: recent.length ? { dispatched: recent.length } : {},
    };
    const data = {
      type: "automation", id: a.id, kind: a.kind, target: a.target, spec: a.spec, enabled: a.enabled, last_evaluated_at: iso(a.last), next_due_at: iso(a.next), description: a.note ?? null,
      ...engine,
      links: { evaluations: w.relation(aref, "evaluations", evals, REL) },
    };
    addIndex("automations", a.id, aref, w.resource(data));
    return data;
  });
  const backfillRows = sim.backfills.map(b => {
    const rs = sim.runs.filter(r => b.runs.includes(r.id));
    const data = {
      type: "backfill", id: b.id, target: assetRef(b.target), selection: { partition_keys: b.partitions, from: null, to: null },
      status: rs.some(r => r.status === "running") ? "running" : "succeeded", actor: b.actor, created_at: iso(b.created),
      progress: { requested: b.partitions.length, succeeded: rs.filter(r => r.status === "succeeded").length, running: rs.filter(r => r.status === "running").length, failed: rs.filter(r => r.status === "failed").length },
      runs: b.runs.map(runRef),
    };
    addIndex("backfills", b.id, { type: "backfill", id: b.id }, w.resource(data));
    return data;
  });

  // ---------------------------------------------------------------- lineage
  const edges: J[] = [];
  for (const t of sim.tasks) {
    for (const i of t.inputs) edges.push({ type: "lineage_edge", id: "lineage_edge:d:" + digest(`${i}>${t.id}`).slice(7, 31), from: assetRef(i), to: taskRef(t.id), layer: "declared", evidence: { kind: "definition", revision: t.revision }, confidence: "declared" });
    for (const o of t.outputs) edges.push({ type: "lineage_edge", id: "lineage_edge:d:" + digest(`${t.id}>${o}`).slice(7, 31), from: taskRef(t.id), to: assetRef(o), layer: "declared", evidence: { kind: "definition", revision: t.revision }, confidence: "declared" });
  }
  const execSeen = new Set<string>();
  for (const m of realMats) {
    const k = m.attempt.task + ">" + m.asset;
    if (execSeen.has(k)) continue;
    execSeen.add(k);
    edges.push({ type: "lineage_edge", id: "lineage_edge:e:" + digest(k).slice(7, 31), from: taskRef(m.attempt.task), to: assetRef(m.asset), layer: "execution", evidence: { kind: "materialization", materialization: { type: "materialization", id: m.id } }, confidence: "verified", observed_at: iso(m.at) });
  }
  for (const e of sim.observedEdges) edges.push({ type: "lineage_edge", id: "lineage_edge:o:" + digest(JSON.stringify(e)).slice(7, 31), from: e.from, to: e.to, layer: e.layer, evidence: e.evidence, confidence: e.confidence, observed_at: iso(sim.cut - 3600000) });
  edges.sort((a, b) => ((a.id as string) < (b.id as string) ? -1 : 1));

  // ------------------------------------------------------------ collections
  w.boundary();
  // Each collection starts its own pack, so a small collection the shell
  // lists (holds, automations) never shares a pack with a large one.
  const put = (name: string, rows: J[]) => { w.boundary(); collections[name] = w.paged({ collection: name }, rows, PAGE); };
  const deployment = { type: "deployment", id: inc, namespace: sim.namespace, backend: sim.backend, active: true, links: { runs: w.relation(dep, "runs", runsNewest.map(r => runRef(r.id)), 500) } };
  addIndex("deployments", inc, dep, w.resource(deployment));
  put("deployments", [deployment]);
  put("assets", assetRows);
  put("tasks", taskRows);
  put("runs", runRows);
  put("workers", workerRows);
  put("materializations", realMats.map(matJson));
  put("coverage_records", coverageRecs.map(matJson));
  put("check_results", checkRows);
  put("recovery_holds", holdRows);
  put("automations", automationRows);
  put("automation_evaluations", evalRows);
  put("backfills", backfillRows);
  put("lineage_edges", edges);

  // ---------------------------------------------------------------- derived
  w.boundary();
  const idIndex: Record<string, unknown> = {};
  for (const [c, rows] of Object.entries(index)) idIndex[c] = w.idIndex(c, rows, SHARD);
  // Search: two-character prefix shards over every term of every document.
  const docs: { ref: J; title: string; detail: string | null; terms: string[] }[] = [
    ...sim.assets.map(a => ({ ref: assetRef(a.key), title: a.key, detail: `${a.kind === "observed_dataset" ? "observed dataset" : "asset"} · ${a.group}`, terms: [a.key, ...a.key.split(/[._]/)] })), // group and tags are facets, not search terms,
    ...sim.tasks.map(t => ({ ref: taskRef(t.id), title: t.id, detail: `task · ${t.group}`, terms: [t.id, ...t.id.split("_")] })),
    ...sim.workers.map(x => ({ ref: workerRef(x.incarnation), title: x.logical, detail: `worker · ${x.pool} · ${x.host}`, terms: [x.logical, x.host, x.incarnation] })),
    ...sim.automations.map(a => ({ ref: { type: "automation", id: a.id }, title: a.id, detail: `${a.kind} · ${a.spec}`, terms: [a.id, ...a.id.split("_")] })),
    ...[...new Set(sim.runs.map(r => r.job))].map(j => ({ ref: { type: "job", id: j }, title: j, detail: "job", terms: [j, ...j.split("_")] })),
  ];
  const shards = new Map<string, typeof docs>();
  for (const d of docs) {
    const prefixes = new Set(d.terms.map(t => t.toLowerCase().slice(0, 2)).filter(p => p.length === 2));
    for (const p of prefixes) (shards.get(p) ?? shards.set(p, []).get(p)!).push(d);
  }
  // A prefix with too many documents is refined to longer prefixes; the reader
  // uses the longest shard prefix that starts the query.
  const SEARCH_SHARD_DOCS = 1500;
  const refined: [string, typeof docs][] = [];
  const refine = (prefix: string, ds: typeof docs) => {
    if (ds.length <= SEARCH_SHARD_DOCS) { refined.push([prefix, ds]); return; }
    const n = prefix.length + 1, sub = new Map<string, typeof docs>(), short: typeof docs = [];
    for (const d of ds) {
      const ps = new Set(d.terms.map(t => t.toLowerCase()).filter(t => t.startsWith(prefix) && t.length >= n).map(t => t.slice(0, n)));
      if (d.terms.some(t => t.toLowerCase() === prefix)) short.push(d);
      for (const p of ps) (sub.get(p) ?? sub.set(p, []).get(p)!).push(d);
    }
    // A term shared by more documents than a shard holds (for example
    // "table") is too common to index; those documents stay findable by
    // their full names and other terms.
    if (short.length && short.length <= SEARCH_SHARD_DOCS) refined.push([prefix, short]);
    for (const [p, xs] of sub) refine(p, xs);
  };
  for (const [p, ds] of shards) refine(p, ds);
  const search = {
    covers: ["asset", "task", "worker", "automation", "job"], prefix_length: 2,
    shards: refined.sort(([a], [b]) => (a < b ? -1 : 1)).map(([prefix, ds]) => ({ prefix, ref: w.derived("search", ["assets", "tasks", "workers", "automations", "runs"], ds, { prefix }) })),
  };
  const facetFields: Record<string, Record<string, number>> = { kind: {}, health: {}, group: {}, owner: {}, tag: {}, partitioned: {} };
  for (const s of assetStatus) {
    const inc1 = (f: string, v: string) => { facetFields[f][v] = (facetFields[f][v] ?? 0) + 1; };
    inc1("kind", s.kind as string); inc1("health", s.health as string); inc1("group", s.group as string);
    for (const o of s.owners as string[]) inc1("owner", o);
    for (const t of s.tags as string[]) inc1("tag", t);
    inc1("partitioned", String(s.partitioned));
  }
  const facets = { assets: w.derived("facets", ["assets"], { collection: "assets", fields: facetFields }) };
  const nodes = [...sim.assets.map(a => ({ ref: assetRef(a.key), group: a.group, kind: a.kind })), ...sim.tasks.map(t => ({ ref: taskRef(t.id), group: t.group, kind: "task" }))];
  // Lineage adjacency, paged: nodes first, then edges.
  const graphPages: J[] = [];
  for (let i = 0; i < nodes.length; i += 1500) graphPages.push({ nodes: nodes.slice(i, i + 1500), edges: [] });
  for (let i = 0; i < edges.length; i += 800) graphPages.push({ nodes: [], edges: edges.slice(i, i + 800) });
  const lineage = w.paged({ name: "lineage", derived_from: ["assets", "tasks", "lineage_edges"] }, graphPages, 1, "derived");

  // Rollups.
  const day = (ms: number) => new Date(ms).toISOString().slice(0, 10);
  const q = (arr: number[], p: number) => { if (!arr.length) return null; const s = arr.slice().sort((x, y) => x - y); return s[Math.min(s.length - 1, Math.floor(p * s.length))]; };
  const td = new Map<string, { task: string; day: string; attempts: number; failed: number; retried: number; d: number[]; qw: number[] }>();
  for (const a of sim.attempts) {
    if (a.started == null) continue;
    const k = a.task + "|" + day(a.started);
    const r = td.get(k) ?? td.set(k, { task: a.task, day: day(a.started), attempts: 0, failed: 0, retried: 0, d: [], qw: [] }).get(k)!;
    r.attempts++; if (a.status === "failed") r.failed++; if (a.number > 1) r.retried++;
    if (a.finished != null) r.d.push(a.finished - a.started);
    if (a.claimed != null) r.qw.push(a.claimed - a.ready);
  }
  const taskDaily = [...td.values()].map(r => ({ task: taskRef(r.task), day: r.day, attempts: r.attempts, failed: r.failed, retried: r.retried,
    duration_p50_ms: q(r.d, 0.5) && Math.round(q(r.d, 0.5)!), duration_p95_ms: q(r.d, 0.95) && Math.round(q(r.d, 0.95)!),
    queue_wait_p50_ms: q(r.qw, 0.5) && Math.round(q(r.qw, 0.5)!), queue_wait_p95_ms: q(r.qw, 0.95) && Math.round(q(r.qw, 0.95)!) }));
  const rd = new Map<string, { job: string; day: string; runs: number; by_status: Record<string, number>; finished: number; duration_ms_sum: number }>();
  for (const r of runRows) {
    const k = r.job + "|" + (r.created_at as string).slice(0, 10);
    const x = rd.get(k) ?? rd.set(k, { job: r.job as string, day: (r.created_at as string).slice(0, 10), runs: 0, by_status: {}, finished: 0, duration_ms_sum: 0 }).get(k)!;
    x.runs++; x.by_status[r.status as string] = (x.by_status[r.status as string] ?? 0) + 1;
    if (r.duration_ms != null) { x.finished++; x.duration_ms_sum += r.duration_ms as number; }
  }
  // Queue wait p95 per job and day (ready -> claimed), for the Overview tile.
  const jobOfRun = new Map(sim.runs.map(r => [r.id, r.job]));
  const qwJob = new Map<string, number[]>();
  for (const a of sim.attempts) if (a.claimed != null) {
    const k = (jobOfRun.get(a.run) ?? "") + "|" + day(a.ready);
    (qwJob.get(k) ?? qwJob.set(k, []).get(k)!).push(a.claimed - a.ready);
  }
  for (const [k, x] of rd) { const v = q(qwJob.get(k) ?? [], 0.95); (x as J).queue_wait_p95_ms = v == null ? null : Math.round(v); }
  const busy = new Map<string, { worker: string; hour: number; busy: number; attempts: number; failed: number }>();
  for (const a of sim.attempts) {
    if (!a.worker || a.started == null) continue;
    const s = a.started, e = a.finished ?? sim.cut;
    for (let h = Math.floor(s / 3600000); h * 3600000 < e; h++) {
      const k = a.worker.incarnation + "|" + h;
      const r = busy.get(k) ?? busy.set(k, { worker: a.worker.incarnation, hour: h, busy: 0, attempts: 0, failed: 0 }).get(k)!;
      r.busy += Math.min(e, (h + 1) * 3600000) - Math.max(s, h * 3600000);
      if (Math.floor(s / 3600000) === h) { r.attempts++; if (a.status === "failed") r.failed++; }
    }
  }
  const workerHourly = [...busy.values()].sort((a, b) => a.hour - b.hour || (a.worker < b.worker ? -1 : 1)).map(r => ({ worker: workerRef(r.worker), hour: iso(r.hour * 3600000), busy_slot_ms: Math.round(r.busy), attempts: r.attempts, failed: r.failed }));
  const openWork = sim.attempts.filter(a => ["queued", "running", "blocked"].includes(a.status)).sort(byNewest).map(a => attemptRows.get(a));
  const SEVERITY = ["held", "failed", "check_failed", "running", "check_warning", "unknown", "healthy", "observed"];
  const roll = (name: string, from: string[], rows: J[] | unknown[], size: number) => w.paged({ name, derived_from: from }, rows as J[], size, "derived");
  const rollups = {
    task_daily: roll("task_daily", ["attempts"], taskDaily, 1000),
    run_daily: roll("run_daily", ["runs"], [...rd.values()], 1000),
    worker_hourly: roll("worker_hourly", ["attempts", "workers"], workerHourly, 2000),
    // Worst first (D10 order), so a reader of the first page sees every problem.
    asset_status: roll("asset_status", ["assets", "materializations", "check_results", "recovery_holds", "attempts"], assetStatus.slice().sort((a, b) => SEVERITY.indexOf(a.health as string) - SEVERITY.indexOf(b.health as string) || ((a.asset as J).id as string).localeCompare((b.asset as J).id as string)), 500),
    open_work: roll("open_work", ["attempts"], openWork, 200),
  };

  const root = {
    type: "export", id: sim.generation, format: { name: "rustflow.read", version: "2.3" }, namespace: sim.namespace,
    captured_at: iso(sim.cut), published_at: iso(sim.published), previous_generation: sim.previousGeneration,
    window: { from: iso(sim.start), to: iso(sim.cut) },
    cut: { kind: "selected_native_sha256", digest: digest(sim.generation + "|cut"), sources: [{
      deployment: dep, backend: sim.backend, read_cut: digest(sim.generation + "|" + inc), captured_at: iso(sim.cut), input_route: "ordinary_inputs",
      counts: { runs: sim.runs.length, attempts: sim.attempts.length, materializations: realMats.length },
      watermarks: { archive_until: iso(sim.cut - 2 * 86400000), hot_history_from: iso(sim.cut - 2 * 86400000) },
    }] },
    coverage: {
      accepted_receipts: "complete", unaccepted_work: "complete", recovery_holds: "complete", checks: "complete", schemas: "partial",
      archives: "complete", observations: "complete", placement: "complete", lifecycle_instants: "complete", worker_identity: "complete",
      automation: "complete", logs: "not_exported", resources: opt.lean ? "not_recorded" : "complete",
    },
    collections, derived: { id_index: idIndex, search, facets, lineage, rollups },
  };
  w.finish(root);
  return { files: w.files, bytes: w.bytes, rawBytes: w.rawBytes, bodies: w.bodies, maxFile: w.maxFile, maxPack: w.maxPack, generation: sim.generation };
}
