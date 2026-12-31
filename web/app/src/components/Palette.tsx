// Global search and command palette (/ or Ctrl/Cmd-K). Searches the export's
// derived search index (or a bounded client index) plus exact-ID lookups
// through the collections' ID indexes. Type prefixes narrow the scope.
import { useEffect, useRef, useState } from "preact/hooks";
import { useApp } from "../app/context.ts";
import { href, refHref } from "../app/router.ts";
import type { Ref, SearchDoc } from "../source/types.ts";

const PREFIX: Record<string, string[]> = { "a:": ["asset"], "t:": ["task"], "r:": ["run", "job"], "w:": ["worker"] };
const KIND_LABEL: Record<string, string> = { asset: "Asset", task: "Task", run: "Run", worker: "Worker", automation: "Automation", job: "Job", page: "Page" };
const PAGES: SearchDoc[] = [
  ["Overview", href.overview()], ["Catalog", href.catalog()], ["Lineage", href.lineage()], ["Runs", href.runs()],
  ["Cluster", href.cluster()], ["Automation", href.automation()], ["Capture", href.capture()], ["Recovery holds", href.recovery()], ["Export information", href.exportInfo()],
].map(([title, h]) => ({ ref: { type: "page", id: h }, title, detail: null }));

interface Hit { doc: SearchDoc; to: string }

export function Palette({ onClose }: { onClose: () => void }) {
  const app = useApp();
  const dlg = useRef<HTMLDialogElement>(null);
  const input = useRef<HTMLInputElement>(null);
  const [q, setQ] = useState("");
  const [hits, setHits] = useState<Hit[]>([]);
  const [sel, setSel] = useState(0);
  const [note, setNote] = useState<string | null>(null);
  useEffect(() => {
    const d = dlg.current!;
    if (!d.open) d.showModal();
    input.current?.focus();
    const restore = document.activeElement as HTMLElement | null;
    return () => restore?.focus?.();
  }, []);
  useEffect(() => {
    let alive = true;
    const text = q.trim();
    const pre = Object.keys(PREFIX).find(p => text.toLowerCase().startsWith(p));
    const types = pre ? PREFIX[pre] : undefined;
    const term = pre ? text.slice(pre.length).trim() : text;
    if (!term) {
      setHits(PAGES.map(doc => ({ doc, to: doc.ref.id! })));
      setNote(null);
      setSel(0);
      return;
    }
    void (async () => {
      const t0 = performance.now();
      const res = await app.src.search(term, { types, limit: 40 });
      const out: Hit[] = res.data.map(doc => ({ doc, to: refHref(doc.ref) ?? "#/" }));
      // Exact IDs: runs and workers by native ID through the ID index.
      for (const type of ["run", "worker", "asset"]) {
        if (types && !types.includes(type)) continue;
        const r = await app.src.get({ type, id: term } as Ref).catch(() => null);
        if (r && !out.some(h => h.doc.ref.type === type && h.doc.ref.id === term)) {
          const dep = (r as { deployment?: { id?: string } }).deployment?.id;
          const ref: Ref = dep ? { type, id: term, deployment: dep } : { type, id: term };
          out.unshift({ doc: { ref, title: term, detail: `exact ${type} ID` }, to: refHref(ref) ?? "#/" });
        }
      }
      if (!alive) return;
      setHits(out);
      setSel(0);
      const ms = Math.round(performance.now() - t0);
      setNote(res.reason ? res.reason : `${out.length} result${out.length === 1 ? "" : "s"} · ${ms} ms`);
      document.documentElement.dataset.lastSearchMs = String(ms);
      document.documentElement.dataset.lastSearchQ = text;
    })().catch(e => alive && setNote(e instanceof Error ? e.message : String(e)));
    return () => { alive = false; };
  }, [q]);
  const go = (h: Hit | undefined) => {
    if (!h) return;
    location.hash = h.to;
    close();
  };
  const close = () => { dlg.current?.close(); onClose(); };
  const onKey = (e: KeyboardEvent) => {
    if (e.key === "ArrowDown") { e.preventDefault(); setSel(s => Math.min(hits.length - 1, s + 1)); }
    else if (e.key === "ArrowUp") { e.preventDefault(); setSel(s => Math.max(0, s - 1)); }
    else if (e.key === "Enter") { e.preventDefault(); go(hits[sel]); }
  };
  useEffect(() => { document.getElementById(`pal-opt-${sel}`)?.scrollIntoView({ block: "nearest" }); }, [sel]);
  const term = q.replace(/^[atrw]:/i, "").trim().toLowerCase();
  const mark = (title: string) => {
    const i = term ? title.toLowerCase().indexOf(term) : -1;
    return i < 0 ? title : <>{title.slice(0, i)}<mark>{title.slice(i, i + term.length)}</mark>{title.slice(i + term.length)}</>;
  };
  return (
    <dialog id="palette" ref={dlg} aria-label="Search" onCancel={e => { e.preventDefault(); close(); }} onClick={e => { if (e.target === dlg.current) close(); }}>
      <div class="pal-box">
        <div class="pal-input">
          <i class="ico ico-search" aria-hidden="true" />
          <input ref={input} value={q} onInput={e => setQ((e.target as HTMLInputElement).value)} onKeyDown={onKey}
            placeholder="Search everything in this export" autocomplete="off" spellcheck={false} role="combobox"
            aria-expanded="true" aria-controls="pal-list" aria-activedescendant={hits.length ? `pal-opt-${sel}` : undefined} aria-label="Search" />
          <kbd>esc</kbd>
        </div>
        <ul id="pal-list" role="listbox" aria-label="Results">
          {hits.map((h, i) => (
            <li key={i} id={`pal-opt-${i}`} role="option" aria-selected={i === sel} onClick={() => go(h)} onMouseMove={() => setSel(i)}>
              <span class="k">{KIND_LABEL[h.doc.ref.type] ?? h.doc.ref.type}</span>
              <span class="t">{mark(h.doc.title)}</span>
              {h.doc.detail && <span class="m">{h.doc.detail}</span>}
            </li>
          ))}
          {!hits.length && q.trim() && <li class="grp">No matches in this export.</li>}
        </ul>
        <div class="pal-foot">
          <span><kbd>↑</kbd><kbd>↓</kbd> move</span><span><kbd>↵</kbd> open</span>
          <span>prefix <kbd>a:</kbd> assets <kbd>t:</kbd> tasks <kbd>r:</kbd> runs <kbd>w:</kbd> workers</span>
          <span class="pal-scope" role="status">{note ?? "Searches the export's prebuilt index; no server"}</span>
        </div>
      </div>
    </dialog>
  );
}
