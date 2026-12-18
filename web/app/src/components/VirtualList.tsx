// Fixed-row-height virtualized list: renders only rows in (and near) the
// viewport so 100,000-row listings scroll smoothly. Uses the window scroll.
import type { ComponentChildren } from "preact";
import { useEffect, useLayoutEffect, useRef, useState } from "preact/hooks";

export function VirtualList<T>({ items, rowHeight, render, header, onNearEnd, label, overscan = 12 }: {
  items: T[]; rowHeight: number; render: (item: T, index: number) => ComponentChildren; header?: ComponentChildren;
  onNearEnd?: () => void; label: string; overscan?: number;
}) {
  const box = useRef<HTMLDivElement>(null);
  const [range, setRange] = useState<[number, number]>([0, 60]);
  const compute = () => {
    const el = box.current;
    if (!el) return;
    const top = el.getBoundingClientRect().top;
    const first = Math.max(0, Math.floor(-top / rowHeight) - overscan);
    const last = Math.min(items.length, Math.ceil((innerHeight - top) / rowHeight) + overscan);
    setRange(r => (r[0] === first && r[1] === last ? r : [first, last]));
    if (onNearEnd && last >= items.length - overscan) onNearEnd();
  };
  useLayoutEffect(compute, [items.length]);
  useEffect(() => {
    let raf = 0;
    const on = () => { cancelAnimationFrame(raf); raf = requestAnimationFrame(compute); };
    addEventListener("scroll", on, { passive: true });
    addEventListener("resize", on);
    return () => { removeEventListener("scroll", on); removeEventListener("resize", on); cancelAnimationFrame(raf); };
  });
  const [a, b] = range;
  return (
    <div class="vlist" role="table" aria-label={label} aria-rowcount={items.length + (header ? 1 : 0)}>
      {header && <div class="vrow vhead" role="row" aria-rowindex={1}>{header}</div>}
      <div ref={box} class="vbody" style={{ height: `${items.length * rowHeight}px` }} role="rowgroup">
        <div class="vwin" style={{ transform: `translateY(${a * rowHeight}px)` }}>
          {items.slice(a, b).map((it, i) => (
            <div class="vrow" role="row" key={a + i} aria-rowindex={a + i + (header ? 2 : 1)} style={{ height: `${rowHeight}px` }}>
              {render(it, a + i)}
            </div>
          ))}
        </div>
      </div>
    </div>
  );
}
