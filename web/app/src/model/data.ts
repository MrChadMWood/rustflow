// Shared, session-memoized reads used by several views. Each returns null
// when the export does not carry the collection, so views can say "not
// exported" instead of "none".
import { once, type App } from "../app/context.ts";
import type { Derived } from "../source/source.ts";
import type {
  AssetStatusRow, Attempt, Automation, Backfill, Consumer, LineageImport, RecoveryHold, Run, RunDailyRow, Source, TaskDailyRow, Worker, WorkerHourlyRow,
} from "../source/types.ts";

export const LIST_MAX = 5000;

export const workers = (app: App) => once("workers", () => app.src.listAll<Worker>("workers", 2000));
export const holds = (app: App) => once("holds", () => app.src.listAll<RecoveryHold>("recovery_holds", LIST_MAX));
export const automations = (app: App) => once("automations", () => app.src.listAll<Automation>("automations", LIST_MAX));
export const backfills = (app: App) => once("backfills", () => app.src.listAll<Backfill>("backfills", LIST_MAX));
export const sources = (app: App) => once("sources", () => app.src.listAll<Source>("sources", LIST_MAX));
export const consumers = (app: App) => once("consumers", () => app.src.listAll<Consumer>("consumers", LIST_MAX));
export const lineageImports = (app: App) => once("lineage_imports", () => app.src.listAll<LineageImport>("lineage_imports", LIST_MAX));
export const assetStatus = (app: App) => once("asset_status", () => app.src.rollup<AssetStatusRow>("asset_status"));
/** The first rows of asset status, worst first: enough for Overview without reading every asset. */
export const assetStatusTop = (app: App) => once("asset_status:top", () => app.src.rollup<AssetStatusRow>("asset_status", { maxRows: 200 }));
export const taskDaily = (app: App) => once("task_daily", () => app.src.rollup<TaskDailyRow>("task_daily"));
export const runDaily = (app: App) => once("run_daily", () => app.src.rollup<RunDailyRow>("run_daily"));
export const workerHourly = (app: App) => once("worker_hourly", () => app.src.rollup<WorkerHourlyRow>("worker_hourly"));
export const openWork = (app: App) => once("open_work", () => app.src.rollup<Attempt>("open_work"));
export const recentRuns = (app: App, n: number) => once("runs:" + n, () => app.src.listAll<Run>("runs", n));

/** Domain coverage code for the cut ("complete", "not_evaluated", ...), or null when unstated. */
export const coverage = (app: App, domain: string): string | null => app.root.coverage[domain] ?? null;
export const evaluated = (app: App, domain: string) => coverage(app, domain) === "complete" || coverage(app, domain) === "complete_within_window";

/** The 14 UTC days ending at the cut (D9 default window). */
export function windowDays(cut: number, n = 14): string[] {
  const out: string[] = [];
  for (let d = n - 1; d >= 0; d--) out.push(new Date(cut - d * 86400000).toISOString().slice(0, 10));
  return out;
}

export type { Derived };
