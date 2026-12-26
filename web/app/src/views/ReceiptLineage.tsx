// Receipt lineage and impact: from one accepted receipt of a run, its
// supplied DATA inputs (upstream) and the receipts that read its outcome
// (downstream, the `consumers` relation), followed one hop at a time. The
// followed path is in the URL (`path`, `via`), so Back retraces it. Every
// hop is checked against the pinned generation: both ends of a followed
// edge must list the same edge with the commits of their own receipts. A
// missing or inconsistent body is refused, never filled from elsewhere.
import { useEffect, useRef } from "preact/hooks";
import { useApp, useAsync, type App } from "../app/context.ts";
import { href } from "../app/router.ts";
import { KV, NR, Show } from "../components/ui.tsx";
import type { Invocation, InvocationRef, LineageEdge, Ref } from "../source/types.ts";

/** Receipts on one followed path; select a new start for a longer one. */
export const PATH_MAX = 16;

const enc = encodeURIComponent;
const dec = (s: string) => { try { return decodeURIComponent(s); } catch { return null; } };

/** `path` is the comma-joined, component-encoded task keys of the path. */
export function parsePath(raw: string | null): string[] | null {
  if (raw == null || raw === "") return null;
  const tasks = raw.split(",").map(dec);
  return tasks.every((t): t is string => !!t) ? tasks : [];
}
const joinPath = (tasks: string[]) => tasks.map(enc).join(",");

class Refused extends Error {}

const same = (r: Ref, inv: Invocation) =>
  r.type === "invocation" && r.task === inv.task && r.run === inv.run.id && r.revision === inv.revision
  && r.deployment === inv.deployment.id;

function invocationRef(inv: Invocation, task: string): InvocationRef {
  return { type: "invocation", deployment: inv.deployment.id!, run: inv.run.id!, revision: inv.revision, task };
}

interface Hop { edge: LineageEdge; task: string; parameter: string }

async function edges(app: App, inv: Invocation, relation: "inputs" | "consumers"): Promise<Hop[] | null> {
  const all = await app.src.relatedAll<LineageEdge>(inv, relation, 1000);
  if (!all) return inv.counts && inv.counts[relation] === 0 ? [] : null;
  if (!all.complete) throw new Refused(`This receipt has more ${relation} than the view reads.`);
  const hops: Hop[] = [];
  for (const e of all.rows) {
    if (e.layer !== "execution" || e.evidence.kind !== "data_input") continue;
    const [self, other, selfCommit] = relation === "inputs" ? [e.to, e.from, e.to_commit] : [e.from, e.to, e.from_commit];
    if (!same(self, inv) || selfCommit !== inv.commit || other.type !== "invocation" || other.run !== inv.run.id
      || other.deployment !== inv.deployment.id || other.revision !== inv.revision || !other.task) {
      throw new Refused("A lineage edge of this receipt names another receipt or commit.");
    }
    hops.push({ edge: e, task: other.task, parameter: String(e.evidence.parameter ?? "") });
  }
  return hops;
}

async function load(app: App, inv: Invocation, path: string[], via: string | null) {
  if (!inv.accepted_attempt || !inv.commit) throw new Refused("This task has no accepted receipt in this run.");
  if (path.length > PATH_MAX) throw new Refused(`A path holds at most ${PATH_MAX} receipts; select a new start.`);
  if (new Set(path).size !== path.length || path.at(-1) !== inv.task) throw new Refused("The path does not end at this receipt.");
  const [up, down] = await Promise.all([edges(app, inv, "inputs"), edges(app, inv, "consumers")]);
  if (path.length > 1) {
    // The hop that reached this receipt: recorded here, and at the
    // previous receipt with the previous receipt's own commit.
    const prev = path[path.length - 2];
    const here = [...(up ?? []), ...(down ?? [])].find(h => h.edge.id === via && h.task === prev);
    const before = await app.src.get<Invocation>(invocationRef(inv, prev));
    if (!here || !before?.commit) throw new Refused("The followed edge is not recorded at this receipt in this generation.");
    const upstream = up?.includes(here) ?? false;
    const back = await edges(app, before, upstream ? "consumers" : "inputs");
    const match = back?.find(h => h.edge.id === here.edge.id && h.task === inv.task && h.parameter === here.parameter);
    if (!match || (upstream ? here.edge.from_commit : here.edge.to_commit) !== before.commit) {
      throw new Refused("The two receipts of the followed edge do not record the same binding.");
    }
  }
  return { up, down };
}

/** Predecessors that supplied no edge here: control-only, or a task a
 *  linked run reused, whose lineage is in the run it is bound from. */
function others(inv: Invocation, up: Hop[] | null) {
  if (!up || !inv.predecessors) return null;
  const rest = inv.predecessors.map(r => r.task).filter(t => !up.some(h => h.task === t)).sort();
  return rest.length ? <p class="faint">Other predecessors, not lineage here: <span class="mono">{rest.join(", ")}</span> (control-only, or reused by a linked run: see <span class="mono">rflow catalog upstream</span>).</p> : null;
}

export function ReceiptLineage({ inv, params }: { inv: Invocation; params: URLSearchParams }) {
  const app = useApp();
  const path = parsePath(params.get("path")) ?? [inv.task];
  const via = params.get("via");
  const key = `${inv.run.id}|${inv.task}|${params.get("path") ?? ""}|${via ?? ""}`;
  const a = useAsync(() => load(app, inv, path, via), [key]);
  const heading = useRef<HTMLHeadingElement>(null);
  // A followed hop moves focus to the receipt it reached.
  useEffect(() => { if (via && a.state !== "loading") heading.current?.focus({ preventScroll: true }); }, [key, a.state]);
  const follow = (h: Hop) => {
    const p = new URLSearchParams(params);
    p.delete("d"); p.delete("attempt");
    p.set("task", h.task); p.set("path", joinPath([...path, h.task])); p.set("via", h.edge.id);
    location.hash = href.run(inv.run.id!, inv.deployment.id, Object.fromEntries(p));
  };
  const list = (hops: Hop[] | null, direction: "upstream" | "downstream") => {
    if (hops === null) return <p><NR kind="not exported" /></p>;
    if (!hops.length) return <p class="faint">none</p>;
    const full = path.length >= PATH_MAX;
    return (
      <ul class="edge-list">{hops.map(h => (
        <li key={h.edge.id}>
          <span class="mono">{h.task}</span> <span class="faint">{direction === "upstream" ? "supplies" : "reads it as"} {h.parameter}</span>
          {" "}{!full && !path.includes(h.task)
            ? <button type="button" class="btn" aria-label={`Follow ${direction} to ${h.task}`} onClick={() => follow(h)}>Follow</button>
            : null}
        </li>
      ))}</ul>
    );
  };
  return (
    <section class="receipt-lineage" aria-labelledby="receipt-lineage-h">
      <h3 id="receipt-lineage-h" ref={heading} tabIndex={-1}><span class="mono">{inv.task}</span> receipt</h3>
      <p class="muted">Supplied DATA inputs between accepted receipts of this run, as the run bound them. This is not observed lineage or proof of actual reads; control-only predecessors are not shown.</p>
      <p>Exact task path: <span class="mono">{path.join(" / ")}</span></p>
      <KV rows={[
        ["Accepted attempt", <span class="mono">{inv.accepted_attempt?.id ?? "—"}</span>],
        ["Commit", <span class="mono">{inv.commit ?? "—"}</span>],
        ["Outcome digest", <span class="mono">{inv.outcome_digest ?? "—"}</span>],
      ]} />
      <Show a={a} what="Reading receipt lineage">{d => (
        <>
          <p class="faint" role="status">Showing receipt {inv.task} in generation {app.root.id}.</p>
          <h4>Upstream</h4>{list(d.up, "upstream")}
          {others(inv, d.up)}
          <h4>Downstream (impact)</h4>{list(d.down, "downstream")}
          {path.length >= PATH_MAX && <p class="gap-note">This path holds {PATH_MAX} receipts; select a task in the timeline to start a new one.</p>}
        </>
      )}</Show>
      {a.state === "error" && <p class="gap-note">Nothing is read from another generation or source; select a task in the timeline to start again.</p>}
    </section>
  );
}
