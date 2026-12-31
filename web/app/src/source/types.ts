// TypeScript mirror of schemas/read/2/read-model.schema.json (rustflow.read/2).
// Optional fields are "not known in this export" when absent or null; an empty
// array means "known to be none". Readers ignore fields they do not know.

export const READ_SCHEMA = "rustflow.read/2";
export const READ_MAJOR = 2;

export type Instant = string;
export type Opt<T> = T | null | undefined;

/** Body `body` of the pack whose uncompressed JSON has this SHA-256 and size. */
export interface ContentRef { pack: string; size: number; body: number }
/** Opaque to views. Static: an absolute pack cursor (the source resolves
 *  same-pack `{body}` cursors before views see them). Server: a token string. */
export type Cursor = ContentRef | string;
export interface Listing { first: Cursor; total: number }

export interface Ref {
  type: string;
  id?: string;
  deployment?: string;
  // invocation refs are composite (no single native ID)
  run?: string;
  revision?: string;
  task?: string;
}
export interface InvocationRef { type: "invocation"; deployment: string; run: string; revision: string; task: string }

export interface PageInfo { number: number; size: number; count: number; total: number; next: Cursor | null }
export interface Page<T> {
  data: T[];
  page: PageInfo;
  collection?: string;
  subject?: Ref;
  relation?: string;
}

export interface CutSource {
  deployment: Ref;
  backend: string;
  read_cut: string;
  captured_at: Instant;
  input_route?: string;
  counts?: Record<string, number>;
  watermarks?: Record<string, Instant | null> | null;
}

export interface ExportRoot {
  type: "export";
  id: string;
  format: { name: "rustflow.read"; version: string };
  namespace: string;
  captured_at: Instant;
  published_at?: Instant | null;
  previous_generation?: string | null;
  window?: { from: Instant; to: Instant } | null;
  cut: { kind: string; digest: string; sources: CutSource[] };
  coverage: Record<string, string>;
  collections: Record<string, Listing>;
  derived: {
    id_index?: Record<string, { first: string; last: string; ref: Cursor }[]>;
    search?: { covers: string[]; prefix_length?: number; shards: { prefix: string; ref: Cursor }[] };
    facets?: Record<string, Cursor>;
    lineage?: Listing;
    rollups?: Record<string, Listing>;
  };
}

export interface Resource { type: string; id?: string; links?: Record<string, Cursor> }

export interface Deployment extends Resource { type: "deployment"; id: string; namespace: string; backend?: string; active?: boolean | null }

export interface Partitioning {
  dimensions: { name: string; kind?: string; calendar_contract?: string | null; timezone?: string | null; values?: string[] | null; revision?: number; state?: string }[];
}

export interface Asset extends Resource {
  type: "asset"; id: string; key: string | null;
  kind?: "asset" | "observed_dataset" | null;
  group?: string | null; owners?: string[] | null; tags?: string[] | null; description?: string | null;
  partitioning?: Partitioning | null;
  producer?: Ref | null; consumers?: Ref[] | null; checks?: string[] | null;
  latest_materialization?: Ref | null; lineage_source?: string | null;
  code?: { ref?: string; revision?: string | null } | null;
  /** Derived summary: newest rows of each relation and the asset's status. */
  summary?: Cursor | null;
  /** Declared roles (structural columns) per deployment and plan revision. */
  structure?: AssetStructure[];
  /** Since 2.3: the description, owners and tags the newest declaring plan revision states. */
  declared?: AssetDeclared;
}

export interface AssetDeclared {
  origin: "declared"; deployment: Ref; revision: string;
  description?: string;
  owners?: { name: string; type?: string }[];
  tags?: { key: string; value?: string }[];
}

export interface AssetStructure {
  deployment: Ref; revision: string;
  roles: Record<string, string[]>;
  bound: { task: Ref; parameter: string; uses: Record<string, string[]>; uses_origin: "python" | "yaml" | "none" }[];
}

/** Derived `asset_summary`: the head of each asset relation, never authority. */
export interface AssetSummary {
  asset: Ref;
  status?: AssetStatusRow | null;
  relations: Record<string, { total: number; complete: boolean; rows: unknown[] }>;
}

export interface Partition extends Resource {
  type: "partition"; asset: Ref; key: string; state: string;
  latest?: Ref | null; attempt?: Ref | null; accepted_at?: Instant | null;
  consumption?: "confirmed" | "pending" | "held" | null;
}

export interface Task extends Resource {
  type: "task"; id: string; deployment?: Ref | null;
  group?: string | null; owners?: string[] | null;
  code?: TaskCode | null;
  /** Since 2.3: the function's docstring. */
  description?: string | null;
  retry_policy?: RetryPolicy | null;
  recovery?: string | null;
  inputs?: TaskInput[] | null; outputs?: TaskOutput[] | null;
  roles?: TaskRole[] | null;
  placement_selector?: Record<string, unknown> | null;
}

/** Where a task's function is; `file` is relative to the source bundle root. */
export interface TaskCode {
  ref?: string; revision?: string | null;
  kind?: string; module?: string; function?: string;
  file?: string | null; line?: number | null; bundle?: string | null;
}
export interface RetryPolicy {
  max_retries?: number; delay_ms?: number; backoff?: string;
  max_delay_ms?: number | null; jitter_permille?: number; retry_on?: unknown;
}
export interface TaskInput { parameter: string; task: Ref; slot: string | null; optional: boolean }
export interface TaskOutput { slot: string; required: boolean; codec: string | null }
export interface TaskRole {
  parameter: string; asset: Ref; roles: Record<string, string[]>;
  uses: Record<string, string[]>; uses_origin: string;
}
/** One observed field: a name and type, never a value. */
export interface ObservedField { name: string; type?: string | null; nullable?: boolean | null; fields?: ObservedField[] | null }
/** What the worker observed when it encoded a value (store format 215). */
export interface ObservedSchema {
  digest: string; format: string; fields: ObservedField[];
  dtype?: string | null; rows?: number | null; shape?: number[] | null;
}
/** Metadata of one accepted value; never its bytes. */
export interface ValueMeta {
  slot: string; bytes: number; version: string; codec: string | null;
  representation: "inline" | "external" | string; format: string | null;
  schema?: ObservedSchema | null;
}

export interface Invocation extends Resource {
  type: "invocation"; deployment: Ref; run: Ref; revision: string; task: string;
  partition_key?: string | null; status: string; epoch?: number | null;
  accepted_attempt?: Ref | null; commit?: string | null; outcome_digest?: string | null; input_route?: string | null;
  counts?: Record<string, number> | null;
  predecessors?: InvocationRef[] | null;
  /** Since 2.3: the accepted commit's values; absent when not recorded. */
  outputs?: ValueMeta[];
  /** Since 2.3, engine source: the asset input slices pinned at the first admission. */
  asset_inputs?: SlicePin[];
}

/** One pinned asset input slice: what was delivered, never what the body read. */
export interface SlicePin {
  parameter: string; asset: Ref; partition_key: string | null;
  state: "bound" | "empty" | "missing" | "out_of_range" | string;
  record: Ref | null; source_run: Ref | null; epoch: number;
}

/** A run's pinned selection in one partition domain. */
export interface RunSelection {
  domain: string; kind?: string | null; revision: number;
  selection: { keys?: string[]; range?: [string, string] } | "all" | null; count: number;
}

export interface Run extends Resource {
  type: "run"; id: string; deployment: Ref;
  job?: string | null;
  trigger?: {
    kind?: string; source?: Ref | null; actor?: string | null;
    key?: string | null; scheduled_at?: Instant | null; upstream?: Ref | null; evaluation?: boolean | null;
  } | null;
  partition_key?: string | null;
  status?: string | null; coverage?: string | null;
  created_at?: Instant | null; started_at?: Instant | null; finished_at?: Instant | null; duration_ms?: number | null;
  counts?: Record<string, number> | null;
  plan_budgets?: { revision: string; task_ms: number; exchange_ms: number; staging_ms: number } | null;
  /** Since 2.3, engine source: the pinned selection per partition domain. */
  partitions?: RunSelection[];
}

export interface PlacementCandidate { worker: Ref; eligible: boolean; reason: string; summary?: string | null }
export interface Attempt extends Resource {
  type: "attempt"; id: string; deployment: Ref; invocation: InvocationRef; number: number; status: string;
  accepted?: boolean | null; outcome?: string | null;
  worker?: Ref | null; placement_revision?: string | null;
  ready_at?: Instant | null; claimed_at?: Instant | null; started_at?: Instant | null; finished_at?: Instant | null;
  queue_wait_ms?: number | null; duration_ms?: number | null;
  error?: { class: string; message?: string | null } | null;
  resources?: { cpu_ms?: number | null; peak_rss_bytes?: number | null } | null;
  placement?: { reason: string; summary?: string | null; as_of?: Instant | null; candidates?: PlacementCandidate[] } | null;
}

export interface Worker extends Resource {
  type: "worker"; id: string; deployment: Ref;
  logical_id?: string | null; pools?: string[] | null; task_groups?: string[] | null; labels?: string[] | null;
  runtime?: Record<string, unknown> | null;
  admission?: "admitting" | "draining" | "stopped" | null;
  registered_at?: Instant | null; last_heartbeat_at?: Instant | null;
  host?: { name?: string | null; cpus?: number | null; memory_bytes?: number | null } | null;
  capacity?: { slots?: number | null } | null;
}

export interface Materialization extends Resource {
  type: "materialization"; id: string; asset: Ref;
  partition_key?: string | null; asset_binding?: string | null; coordinate?: string | null; commit?: string | null;
  version?: string | null; data_changed?: boolean | null;
  producer?: Ref | null; run?: Ref | null; attempt?: Ref | null; accepted_at?: Instant | null;
  metadata?: { rows?: number | null; bytes?: number | null; [k: string]: unknown } | null;
  /** Since 2.3, engine source: every consumer generation given this version. */
  consumers?: MaterializationConsumer[];
}

export interface MaterializationConsumer {
  consumer: Ref; generation: number; current: boolean; state: string; reason?: string | null; run?: Ref | null;
}

/** Since 2.3, engine source: a capture source and its polls (CAP-06). */
export interface Source extends Resource {
  type: "source"; id: string; deployment: Ref; revision: number; cursor?: string | null;
  flow?: string | null; task?: string | null; schema?: string | null;
  schema_history: { revision: number; schema?: string | null; format?: string | null; fields?: { name: string; type: string }[] | null; accepted_at?: Instant }[];
  created_at?: Instant; changed_at?: Instant; counts: Record<string, number>;
}

export interface SourcePoll extends Resource {
  type: "source_poll"; id: string; source: Ref; revision: number; coverage: string;
  commit?: string | null; run?: Ref | null; task?: string | null; epoch?: number | null; cursor?: string | null;
  range?: unknown; gap?: unknown; schema?: string | null; schema_changed: boolean; landed: number;
  actor?: string | null; reason?: string | null; accepted_at: Instant;
}

export interface Consumer extends Resource {
  type: "consumer"; id: string; deployment: Ref; asset: Ref; task: string; parameter: string; generation: number;
  versions?: string; order?: string; start?: Instant | null; limit?: number; allow_empty?: boolean; revision?: number;
  created_at?: Instant; changed_at?: Instant;
  counts: { pending: number; admitted: number; confirmed: number; skipped: number };
}

export interface Application extends Resource {
  type: "application"; id: string; consumer: Ref; generation: number; asset: Ref; partition_key?: string | null;
  commit: string; materialization: Ref; state: string; reason?: string | null; run?: Ref | null; task?: string | null;
  epoch?: number | null; operation?: string | null; sequence?: number | null; version_at?: Instant; admitted_at?: Instant;
  decided_at?: Instant | null; confirmed_commit?: string | null; changed_rows?: number | null; receipt?: string | null;
}

export interface LineageImport extends Resource {
  type: "lineage_import"; id: string; deployment: Ref; location_kind: string; objects?: number; consumed_bytes?: number;
  occurrences: number; invalid?: number; raw?: number; claims: Record<string, number>; native_authority: false;
}

export interface LineageOccurrence extends Resource {
  type: "lineage_occurrence"; id: string; import: Ref; object: string; position: number; length: number; ordinal: number;
  sha256: string; kind: string; error?: string | null; event_type?: string | null; event_time?: string | null;
  producer?: string | null; run_id?: string | null; state: string; text?: string | null; imported_at?: Instant;
}

export interface LineageClaim extends Resource {
  type: "lineage_claim"; kind: string; [k: string]: unknown;
}

export interface CoverageRecord extends Resource {
  type: "coverage"; id: string; asset: Ref; partition_key?: string | null; outcome: string;
  run?: Ref | null; producer?: Ref | null; attempt?: Ref | null; accepted_at?: Instant | null;
}

export interface CheckResult extends Resource {
  type: "check_result"; id: string; asset: Ref; check: string; partition_key?: string | null;
  materialization?: Ref | null; outcome: "passed" | "failed" | "unavailable"; severity?: "error" | "warn" | null;
  /** The recorded verdict: pass, fail, error (could not be evaluated) or not_run (none reported). */
  verdict?: "pass" | "fail" | "error" | "not_run" | null;
  evaluated_at?: Instant | null; value?: string | null; detail?: string | null;
}

export interface SchemaObservation extends Resource {
  type: "schema_observation"; id: string; observed_at?: Instant | null;
  fields: ObservedField[]; provenance?: string | null;
  asset?: Ref; materialization?: Ref | null; digest?: string | null; format?: string | null;
  dtype?: string | null; rows?: number | null; shape?: number[] | null;
}

export interface RecoveryHold extends Resource {
  type: "recovery_hold"; id: string; state: "open" | "resolved";
  scope: { asset?: Ref; partition_key?: string | null; resource?: string | null };
  task?: Ref | null; run?: Ref | null; invocation?: InvocationRef | null; attempt?: Ref | null; opened_at?: Instant | null;
  reason?: string; summary?: string | null;
  pending_inputs?: { asset: Ref; partition_key?: string | null }[] | null;
  resolutions?: string[] | null;
  history?: { resolution: string; actor?: string | null; reason?: string | null; at: Instant }[] | null;
}

export interface AutomationRequest {
  key: string; state: string; reason?: string | null; run?: Ref | null; created_at?: Instant | null;
  outcome?: string | null; finished_at?: Instant | null;
}
export interface Automation extends Resource {
  /** Known kinds: schedule, sensor, condition, backfill, recovery (open). */
  type: "automation"; id: string; kind: string; target?: Ref | null; spec?: string | null;
  enabled?: boolean | null; last_evaluated_at?: Instant | null; next_due_at?: Instant | null; description?: string | null;
  flow?: string | null; state?: string | null; definition?: Record<string, unknown> | null; managed_by?: string | null;
  last_result?: string | null; explanation?: unknown; evaluations?: number | null;
  requests?: AutomationRequest[] | null; request_counts?: Record<string, number> | null;
}
export interface AutomationEvaluation extends Resource {
  type: "automation_evaluation"; id: string; automation: Ref; evaluated_at?: Instant | null;
  result: string; skip_reason?: string | null; requests?: Ref[] | null;
  requested?: number | null; explanation?: unknown; run?: Ref | null;
}
export interface Backfill extends Resource {
  type: "backfill"; id: string; target?: Ref | null;
  selection?: { partition_keys?: string[]; from?: string | null; to?: string | null } | null;
  status?: string | null; actor?: string | null; created_at?: Instant | null;
  progress?: Record<string, number> | null; runs?: Ref[] | null;
}

export interface LineageEdge extends Resource {
  type: "lineage_edge"; id: string; deployment?: Ref; from: Ref; to: Ref;
  layer: "declared" | "execution" | "observed" | "attested";
  evidence: { kind: string; [k: string]: unknown };
  confidence?: "verified" | "reported" | "declared" | null;
  partition_mapping?: { kind: string; [k: string]: unknown } | null;
  observed_at?: Instant | null; from_commit?: string | null; to_commit?: string | null;
}

// ---------------------------------------------------------------- derived rows
export interface IdIndexRow { key: string; ref: Ref; resource: Cursor }
export interface SearchDoc { ref: Ref; title: string; detail?: string | null; terms?: string[] }
export interface Facets { collection: string; fields: Record<string, Record<string, number>> }
export interface LineageGraph { nodes: { ref: Ref; group?: string | null; kind?: string | null }[]; edges: LineageEdge[] }
export interface TaskDailyRow {
  task: Ref; day: string; attempts: number; failed?: number; retried?: number;
  duration_p50_ms?: number | null; duration_p95_ms?: number | null; queue_wait_p50_ms?: number | null; queue_wait_p95_ms?: number | null;
}
export interface RunDailyRow { job: string; day: string; runs: number; by_status: Record<string, number>; finished?: number; duration_ms_sum?: number; queue_wait_p95_ms?: number | null }
export interface WorkerHourlyRow { worker: Ref; hour: Instant; busy_slot_ms: number; attempts?: number; failed?: number }
export interface AssetStatusRow {
  asset: Ref; health: string; reason?: { code: string; summary?: string | null; ref?: Ref | null } | null;
  kind?: string | null; group?: string | null; owners?: string[] | null; tags?: string[] | null; description?: string | null;
  partitioned?: boolean | null; producer?: Ref | null;
  latest_accepted_at?: Instant | null; latest_partition_key?: string | null;
  recent_partitions?: { key: string; state: string }[] | null;
  partition_counts?: Record<string, number> | null;
  checks?: { passed?: number; failed?: number; warned?: number; total?: number } | null;
}

export type AnyResource = Deployment | Asset | Partition | Task | Invocation | Run | Attempt | Worker | Materialization
  | CoverageRecord | CheckResult | SchemaObservation | RecoveryHold | Automation | AutomationEvaluation | Backfill | LineageEdge;

/** Canonical collection name for each resource type that has one. */
export const COLLECTION_OF: Record<string, string> = {
  deployment: "deployments", asset: "assets", task: "tasks", run: "runs",
  worker: "workers", materialization: "materializations", coverage: "coverage_records",
  check_result: "check_results", recovery_hold: "recovery_holds", automation: "automations",
  automation_evaluation: "automation_evaluations", backfill: "backfills", lineage_edge: "lineage_edges",
};

/** Stable string key of a typed ref, used for maps and URLs (never parsed back). */
export function refKey(r: Ref): string {
  if (r.type === "invocation") return `invocation\u0000${r.deployment}\u0000${r.run}\u0000${r.revision}\u0000${r.task}`;
  return `${r.type}\u0000${r.deployment ?? ""}\u0000${r.id ?? ""}`;
}
export function sameRef(a: Opt<Ref>, b: Opt<Ref>): boolean {
  return !!a && !!b && refKey(a) === refKey(b);
}
