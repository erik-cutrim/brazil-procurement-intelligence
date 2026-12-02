import type { Formatter } from "@/lib/format";

/** Horizontal bars with the value written out: readable without the chart. */
export function Bars({
  rows,
  label,
  f,
}: {
  rows: { name: string; value: number }[];
  label: string;
  f: Formatter;
}) {
  const max = Math.max(1, ...rows.map((r) => r.value));
  return (
    <ul className="bars" aria-label={label}>
      {rows.map((r) => (
        <li key={r.name}>
          <span>{r.name}</span>
          <span className="track" aria-hidden="true">
            <span className="bar" style={{ display: "block", width: `${(r.value / max) * 100}%` }} />
          </span>
          <span className="value">{f.number(r.value)}</span>
        </li>
      ))}
    </ul>
  );
}
