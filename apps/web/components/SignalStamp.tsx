import type { Severity } from "@/lib/api";
import type { Formatter } from "@/lib/format";

export function SignalStamp({
  type,
  severity,
  f,
  land = false,
}: {
  type: string;
  severity: Severity;
  f: Formatter;
  land?: boolean;
}) {
  return (
    <span className={land ? "stamp stamp-land" : "stamp"} data-severity={severity}>
      {f.signal(type)}
      <small>
        {f.locale === "en" ? `${f.severity(severity)} severity` : `gravidade ${f.severity(severity)}`}
      </small>
    </span>
  );
}
