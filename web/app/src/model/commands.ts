// Copyable CLI commands. The app never acts; these name the exact native
// identities from the export and leave host-specific values ($DB, $SOURCE,
// $ACTOR, $REASON, ...) as shell variables for an authorized operator.
import type { InvocationRef, RecoveryHold } from "../source/types.ts";

const q = (s: string) => (/^[A-Za-z0-9_.:/@+-]+$/.test(s) ? s : `'${s.replace(/'/g, `'\\''`)}'`);

export const cmd = {
  holdInspect: (inv: InvocationRef) => `flow recovery hold "$DB" ${q(inv.run)} ${q(inv.revision)} ${q(inv.task)} --json`,
  recoveryList: () => `flow recovery list "$DB" --limit 32 --json`,
  resolve(kind: string, h: RecoveryHold): string | null {
    const inv = h.invocation;
    if (!inv) return null;
    const ids = `${q(inv.run)} ${q(inv.revision)} ${q(inv.task)}`;
    switch (kind) {
      case "reconcile_once": return `flow recovery reconcile-once "$DB" "$NAMESPACE" "$INCARNATION" ${ids} ${q(h.attempt?.id ?? "$ATTEMPT")} "$HOLD_GENERATION" "$VALUE" "$ACTOR" "$REASON" --json`;
      case "repeat_once": return `flow recovery repeat-once "$DB" "$NAMESPACE" "$INCARNATION" ${ids} "$ACTOR" "$REASON" --json`;
      case "release_without_repeat": return `flow recovery release-without-repeat "$DB" "$NAMESPACE" "$INCARNATION" ${ids} "$ACTOR" "$REASON" --json`;
      default: return null;
    }
  },
  resume: () => `flow resume "$SOURCE" --db "$DB"`,
  rerunDry: (task: string) => `flow rerun "$SOURCE" --from-db "$DB" --task ${q(task)} --dry-run`,
  inspect: () => `flow inspect --db "$DB"`,
};
