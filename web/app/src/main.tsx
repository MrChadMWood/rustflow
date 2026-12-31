import { render } from "preact";
import { useEffect, useState } from "preact/hooks";
import "./styles.css";
import { AppContext, type App } from "./app/context.ts";
import { href, useRoute } from "./app/router.ts";
import { Palette } from "./components/Palette.tsx";
import { ErrorBox } from "./components/ui.tsx";
import { dateTime, duration } from "./model/format.ts";
import * as data from "./model/data.ts";
import { StaticSource } from "./source/static.ts";
import { AssetView } from "./views/Asset.tsx";
import { AutomationView } from "./views/Automation.tsx";
import { CaptureView } from "./views/Capture.tsx";
import { CatalogView } from "./views/Catalog.tsx";
import { ClusterView } from "./views/Cluster.tsx";
import { ExportView } from "./views/Export.tsx";
import { LineageView } from "./views/Lineage.tsx";
import { OverviewView } from "./views/Overview.tsx";
import { RecoveryView } from "./views/Recovery.tsx";
import { RunView } from "./views/Run.tsx";
import { RunsView } from "./views/Runs.tsx";
import { TaskView } from "./views/Task.tsx";
import { WorkerView } from "./views/Worker.tsx";

// One source per session. A future live mode swaps this line for HttpSource.
const src = new StaticSource(new URL("./", location.href));

const NAV: { id: string; label: string; icon: string; href: string }[] = [
  { id: "", label: "Overview", icon: "home", href: href.overview() },
  { id: "catalog", label: "Catalog", icon: "catalog", href: href.catalog() },
  { id: "lineage", label: "Lineage", icon: "graph", href: href.lineage() },
  { id: "runs", label: "Runs", icon: "runs", href: href.runs() },
  { id: "cluster", label: "Cluster", icon: "cluster", href: href.cluster() },
  { id: "automation", label: "Automation", icon: "clock", href: href.automation() },
  { id: "capture", label: "Capture", icon: "catalog", href: href.capture() },
  { id: "recovery", label: "Recovery", icon: "lock", href: href.recovery() },
];
const SECTION: Record<string, string> = { assets: "catalog", tasks: "runs", workers: "cluster" };

function initialTheme(): "light" | "dark" {
  try {
    const saved = localStorage.getItem("rustflow.theme");
    if (saved === "light" || saved === "dark") return saved;
  } catch { /* storage unavailable */ }
  return matchMedia("(prefers-color-scheme: dark)").matches ? "dark" : "light";
}

function Shell({ app }: { app: App }) {
  const route = useRoute();
  const [theme, setTheme] = useState(initialTheme);
  const [palette, setPalette] = useState(false);
  const [openHolds, setOpenHolds] = useState<number | null>(null);
  useEffect(() => { document.documentElement.dataset.theme = theme; }, [theme]);
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => {
      const t = e.target as HTMLElement;
      const typing = t && (t.tagName === "INPUT" || t.tagName === "TEXTAREA" || t.tagName === "SELECT" || t.isContentEditable);
      if ((e.key === "k" && (e.metaKey || e.ctrlKey)) || (e.key === "/" && !typing)) { e.preventDefault(); setPalette(true); }
    };
    addEventListener("keydown", onKey);
    return () => removeEventListener("keydown", onKey);
  }, []);
  useEffect(() => { void data.holds(app).then(h => setOpenHolds(h ? h.rows.filter(x => x.state === "open").length : null), () => {}); }, [app]);
  useEffect(() => {
    // Move focus to the page heading region on navigation for screen readers.
    document.getElementById("main")?.focus({ preventScroll: true });
    scrollTo(0, 0);
  }, [route.path.join("/")]);
  const section = SECTION[route.path[0]] ?? route.path[0] ?? "";
  const age = app.root.published_at ? Date.now() - Date.parse(app.root.published_at) : Date.now() - app.cut;
  const stale = age > 2 * 3600000;
  const toggle = () => {
    const next = theme === "dark" ? "light" : "dark";
    setTheme(next);
    try { localStorage.setItem("rustflow.theme", next); } catch { /* ignore */ }
  };
  return (
    <>
      <a class="skip" href="#main" onClick={e => { e.preventDefault(); document.getElementById("main")?.focus(); }}>Skip to content</a>
      <div class="shell">
        <nav class="rail" aria-label="Primary">
          <a class="brand" href="#/" aria-label="RustFlow overview">
            <svg viewBox="0 0 32 32" width="26" height="26" aria-hidden="true"><path d="M6 7h5c8 0 3 18 12 18h3M6 25h5c8 0 3-18 12-18h3" fill="none" stroke="currentColor" stroke-width="3" /><circle cx="6" cy="7" r="3.6" /><circle cx="6" cy="25" r="3.6" /><circle cx="26" cy="7" r="3.6" /><circle cx="26" cy="25" r="3.6" /></svg>
            <span>RustFlow</span>
          </a>
          <ul>
            {NAV.map(n => (
              <li key={n.id}>
                <a href={n.href} aria-current={section === n.id ? "page" : undefined}>
                  <i class={`ico ico-${n.icon}`} aria-hidden="true" /><span>{n.label}</span>
                  {n.id === "recovery" && openHolds ? <b class="count" aria-label={`${openHolds} open holds`}>{openHolds}</b> : null}
                </a>
              </li>
            ))}
          </ul>
          <div class="rail-foot">
            <a href={href.exportInfo()} aria-current={section === "export" ? "page" : undefined}><i class="ico ico-info" aria-hidden="true" /><span>Export</span></a>
          </div>
        </nav>
        <div class="frame">
          <header class="topbar">
            <button class="search-trigger" type="button" aria-haspopup="dialog" aria-keyshortcuts="/ Control+K Meta+K" onClick={() => setPalette(true)}>
              <i class="ico ico-search" aria-hidden="true" /><span>Search assets, tasks, runs, workers…</span><kbd>/</kbd>
            </button>
            <a class="cut" href={href.exportInfo()} title="Everything on every page is as of this export cut. Republish the export to see newer state.">
              <span class="pill"><span class={`dot${stale ? " stale" : ""}`} aria-hidden="true" />
                <span><span class="long">Export cut </span><b>{dateTime(app.root.captured_at)}</b></span>
              </span>
              <span class={`age${stale ? " stale" : ""}`}>{stale ? "old export · " : ""}{duration(Math.max(0, age))} old</span>
            </a>
            <button class="icon-btn" type="button" aria-label={theme === "dark" ? "Use light theme" : "Use dark theme"} aria-pressed={theme === "dark"} onClick={toggle}>
              <i class="ico ico-theme" aria-hidden="true" />
            </button>
          </header>
          <main id="main" tabIndex={-1}>
            <Page path={route.path} params={route.params} />
          </main>
        </div>
      </div>
      {palette && <Palette onClose={() => setPalette(false)} />}
    </>
  );
}

function Page({ path, params }: { path: string[]; params: URLSearchParams }) {
  const [a, b, c] = path;
  switch (a ?? "") {
    case "": return <OverviewView />;
    case "catalog": return <CatalogView params={params} />;
    case "assets": return b ? <AssetView id={b} tab={c ?? "overview"} params={params} /> : <CatalogView params={params} />;
    case "lineage": return <LineageView params={params} />;
    case "runs": return b ? <RunView id={b} params={params} /> : <RunsView params={params} />;
    case "tasks": return b ? <TaskView id={b} deployment={params.get("d")} /> : <RunsView params={params} />;
    case "cluster": return <ClusterView />;
    case "workers": return b ? <WorkerView id={b} deployment={params.get("d")} /> : <ClusterView />;
    case "automation": return <AutomationView params={params} />;
    case "capture": return <CaptureView params={params} />;
    case "recovery": return <RecoveryView />;
    case "export": return <ExportView />;
    default: return <ErrorBox error={new Error("No such page. Use the navigation or search.")} />;
  }
}

async function boot() {
  const mount = document.getElementById("app")!;
  try {
    const root = await src.root();
    const app: App = { src, root, cut: Date.parse(root.captured_at) };
    document.title = `RustFlow · ${root.namespace}`;
    mount.textContent = "";
    render(<AppContext.Provider value={app}><Shell app={app} /></AppContext.Provider>, mount);
  } catch (e) {
    document.documentElement.dataset.theme = initialTheme();
    mount.textContent = "";
    render(
      <main class="boot-error" id="main">
        <h1>RustFlow</h1>
        <ErrorBox error={e instanceof Error ? e : new Error(String(e))} />
        <p class="muted">This app reads a published rustflow.read export from the same directory (catalog-v1.json). It never contacts a server or RustFlow process.</p>
      </main>,
      mount,
    );
  }
}
void boot();
