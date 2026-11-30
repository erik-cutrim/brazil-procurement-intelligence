import { SEVERITY_LABELS, SIGNAL_LABELS } from "@/lib/format";
import type { Severity } from "@/lib/api";

export function SignalStamp({
  type,
  severity,
  land = false,
}: {
  type: string;
  severity: Severity;
  land?: boolean;
}) {
  return (
    <span className={land ? "stamp stamp-land" : "stamp"} data-severity={severity}>
      {SIGNAL_LABELS[type] ?? type}
      <small>gravidade {SEVERITY_LABELS[severity]}</small>
    </span>
  );
}
