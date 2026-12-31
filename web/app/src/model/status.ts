// One status vocabulary: every state has a class (color), an icon and a word.
// Unknown values from an open enum render as "Other: <value>".

interface StatusInfo { label: string; cls: string; icon: string }

const S: Record<string, StatusInfo> = {
  succeeded: { label: "Succeeded", cls: "succeeded", icon: "ok" },
  materialized: { label: "Materialized", cls: "materialized", icon: "ok" },
  passed: { label: "Passed", cls: "passed", icon: "ok" },
  healthy: { label: "Healthy", cls: "succeeded", icon: "ok" },
  admitting: { label: "Admitting", cls: "active", icon: "ok" },
  confirmed: { label: "Consumed", cls: "succeeded", icon: "ok" },
  admitted: { label: "Admitted", cls: "running", icon: "run" },
  void: { label: "Void", cls: "skipped", icon: "skip" },
  completed_empty: { label: "Empty (complete)", cls: "empty", icon: "empty" },
  no_op: { label: "No-op (complete)", cls: "empty", icon: "empty" },
  failed: { label: "Failed", cls: "failed", icon: "fail" },
  upstream_failed: { label: "Upstream failed", cls: "upstream_failed", icon: "fail" },
  check_failed: { label: "Check failed", cls: "failed", icon: "fail" },
  running: { label: "Running", cls: "running", icon: "run" },
  queued: { label: "Queued", cls: "queued", icon: "queued" },
  ready: { label: "Ready", cls: "queued", icon: "queued" },
  waiting: { label: "Waiting", cls: "queued", icon: "queued" },
  deferred: { label: "Deferred", cls: "queued", icon: "queued" },
  retry_waiting: { label: "Retry waiting", cls: "warn", icon: "warn" },
  blocked: { label: "Blocked", cls: "blocked", icon: "queued" },
  missing: { label: "Missing", cls: "missing", icon: "queued" },
  pending: { label: "Not yet consumed", cls: "queued", icon: "queued" },
  skipped: { label: "Skipped", cls: "skipped", icon: "skip" },
  cancelled: { label: "Cancelled", cls: "skipped", icon: "skip" },
  check_warning: { label: "Check warning", cls: "warn", icon: "warn" },
  warn: { label: "Warning", cls: "warn", icon: "warn" },
  stale: { label: "Heartbeat stale", cls: "stale", icon: "warn" },
  draining: { label: "Draining", cls: "draining", icon: "warn" },
  held: { label: "Held", cls: "held", icon: "lock" },
  unknown_effects: { label: "Unknown effects", cls: "held", icon: "unknown" },
  unknown: { label: "Unknown", cls: "queued", icon: "unknown" },
  not_evaluated: { label: "Not evaluated", cls: "queued", icon: "unknown" },
  not_run: { label: "Not run", cls: "queued", icon: "unknown" },
  check_error: { label: "Not evaluated (error)", cls: "queued", icon: "unknown" },
  observed: { label: "Observed", cls: "queued", icon: "info" },
  open: { label: "Open", cls: "held", icon: "lock" },
  resolved: { label: "Resolved", cls: "succeeded", icon: "ok" },
  enabled: { label: "Enabled", cls: "active", icon: "ok" },
  disabled: { label: "Disabled", cls: "skipped", icon: "skip" },
  requested: { label: "Requested", cls: "succeeded", icon: "ok" },
};

export function status(code: string | null | undefined): StatusInfo {
  if (code == null) return { label: "Not recorded", cls: "queued", icon: "unknown" };
  return S[code] ?? { label: `Other: ${code}`, cls: "queued", icon: "info" };
}

/** CSS hue variable for marks (bars, segments, cells). */
export function hue(code: string | null | undefined): string {
  switch (status(code).cls) {
    case "succeeded": case "materialized": case "passed": case "active": return "ok";
    case "failed": case "upstream_failed": return "fail";
    case "running": return "run";
    case "warn": case "stale": case "draining": return "warn";
    case "held": return "held";
    case "empty": return "ok";
    default: return "queued";
  }
}

export const TERMINAL = new Set(["succeeded", "failed", "skipped", "upstream_failed", "cancelled", "unknown_effects"]);

export const PLACEMENT_REASON: Record<string, string> = {
  eligible: "Eligible",
  group_not_in_profile: "Task group not in worker profile",
  draining: "Worker is draining",
  runtime_mismatch: "Runtime mismatch",
  heartbeat_stale: "Heartbeat stale",
  capacity_full: "Capacity full",
  no_eligible_capacity: "No eligible capacity",
  blocked_by_hold: "Blocked by a recovery hold",
  waiting_for_predecessor: "Waiting for a predecessor",
};

export const RESOLUTION: Record<string, { label: string; consequence: string }> = {
  reconcile_once: { label: "Reconcile: the effect completed", consequence: "After checking the destination, record the held attempt's result. The task never runs again; the next resume runs downstream work with the reconciled value." },
  repeat_once: { label: "Deliberately repeat", consequence: "Record one deliberate repeat. A derived replacement is submitted with the original definition and inputs; the next resume runs it. Use only when repeating the effect is safe." },
  release_without_repeat: { label: "Release without repeat", consequence: "Release the protected exclusion while keeping the once admission. The task is not repeated; independent work may proceed." },
};

export const COVERAGE_TEXT: Record<string, string> = {
  complete: "Complete for the cut",
  complete_within_window: "Complete within the export window",
  partial: "Partial",
  not_evaluated: "Not evaluated by this export",
  not_recorded: "Not recorded by RustFlow",
  not_exported: "Not exported",
  not_claimed: "Not claimed",
  not_proven: "Not proven",
  accepted_receipts_only: "Accepted receipts only",
  observed_only: "Observed when values were encoded; never inferred",
};
