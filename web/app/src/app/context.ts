import { createContext } from "preact";
import { useContext, useEffect, useRef, useState } from "preact/hooks";
import type { Source } from "../source/source.ts";
import type { ExportRoot } from "../source/types.ts";

export interface App { src: Source; root: ExportRoot; cut: number }
export const AppContext = createContext<App>(null as unknown as App);
export const useApp = () => useContext(AppContext);

export type Async<T> = { state: "loading" } | { state: "ok"; value: T } | { state: "error"; error: Error };

/** Load once per dependency change; stale responses are ignored. */
export function useAsync<T>(fn: () => Promise<T>, deps: unknown[]): Async<T> {
  const [s, set] = useState<Async<T>>({ state: "loading" });
  const seq = useRef(0);
  useEffect(() => {
    const n = ++seq.current;
    set({ state: "loading" });
    fn().then(
      value => { if (n === seq.current) set({ state: "ok", value }); },
      error => { if (n === seq.current) set({ state: "error", error: error instanceof Error ? error : new Error(String(error)) }); },
    );
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, deps);
  return s;
}

/** Session-scoped memo for derived view data (source files are immutable per generation). */
const memo = new Map<string, Promise<unknown>>();
export function once<T>(key: string, fn: () => Promise<T>): Promise<T> {
  let p = memo.get(key) as Promise<T> | undefined;
  if (!p) {
    p = fn();
    memo.set(key, p);
    p.catch(() => memo.delete(key));
  }
  return p;
}
