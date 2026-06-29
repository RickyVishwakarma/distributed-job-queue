import type { Worker } from "../lib/api";
import { timeAgo } from "../lib/ui";

interface Props {
  workers: Worker[];
}

export default function WorkersPanel({ workers }: Props) {
  return (
    <div className="rounded-xl border border-slate-800 bg-slate-900">
      <div className="border-b border-slate-800 px-5 py-3">
        <h2 className="text-lg font-semibold text-slate-100">Workers</h2>
      </div>
      <ul className="divide-y divide-slate-800/60">
        {workers.length === 0 && (
          <li className="px-5 py-6 text-center text-slate-500">No workers connected.</li>
        )}
        {workers.map((w) => (
          <li key={w.id} className="flex items-center justify-between px-5 py-3">
            <div className="min-w-0">
              <div className="truncate font-mono text-sm text-slate-200">{w.hostname}</div>
              <div className="text-xs text-slate-500">
                queues: {w.queues.join(", ")} · concurrency {w.concurrency}
              </div>
            </div>
            <div className="flex items-center gap-2 whitespace-nowrap">
              <span className="h-2 w-2 rounded-full bg-emerald-500" />
              <span className="text-xs text-slate-400">{timeAgo(w.lastHeartbeat)}</span>
            </div>
          </li>
        ))}
      </ul>
    </div>
  );
}
