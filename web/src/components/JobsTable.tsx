import { useState } from "react";
import type { Job, JobState } from "../lib/api";
import { cancelJob } from "../lib/api";
import { stateBadge, stateLabel, timeAgo } from "../lib/ui";

const FILTERS: Array<{ value: string; label: string }> = [
  { value: "", label: "All" },
  { value: "running", label: "Running" },
  { value: "completed", label: "Completed" },
  { value: "retrying", label: "Retrying" },
  { value: "dead_letter", label: "Dead letter" },
  { value: "cancelled", label: "Cancelled" },
];

const CANCELLABLE: JobState[] = ["pending", "queued", "retrying", "running"];

interface Props {
  jobs: Job[];
  filter: string;
  onFilter: (f: string) => void;
  onChanged: () => void;
}

export default function JobsTable({ jobs, filter, onFilter, onChanged }: Props) {
  const [cancelling, setCancelling] = useState<string | null>(null);

  async function handleCancel(id: string) {
    setCancelling(id);
    try {
      await cancelJob(id);
      onChanged();
    } catch {
      /* ignore — table will reflect reality on next poll */
    } finally {
      setCancelling(null);
    }
  }

  return (
    <div className="rounded-xl border border-slate-800 bg-slate-900">
      <div className="flex flex-wrap items-center justify-between gap-3 border-b border-slate-800 px-5 py-3">
        <h2 className="text-lg font-semibold text-slate-100">Jobs</h2>
        <div className="flex flex-wrap gap-1">
          {FILTERS.map((f) => (
            <button
              key={f.value}
              onClick={() => onFilter(f.value)}
              className={`rounded-md px-3 py-1 text-sm ${
                filter === f.value
                  ? "bg-blue-600 text-white"
                  : "bg-slate-800 text-slate-300 hover:bg-slate-700"
              }`}
            >
              {f.label}
            </button>
          ))}
        </div>
      </div>

      <div className="overflow-x-auto">
        <table className="w-full text-left text-sm">
          <thead className="text-slate-400">
            <tr className="border-b border-slate-800">
              <th className="px-5 py-2 font-medium">Type</th>
              <th className="px-5 py-2 font-medium">State</th>
              <th className="px-5 py-2 font-medium">Attempts</th>
              <th className="px-5 py-2 font-medium">Priority</th>
              <th className="px-5 py-2 font-medium">Updated</th>
              <th className="px-5 py-2 font-medium">Last error</th>
              <th className="px-5 py-2"></th>
            </tr>
          </thead>
          <tbody>
            {jobs.length === 0 && (
              <tr>
                <td colSpan={7} className="px-5 py-10 text-center text-slate-500">
                  No jobs yet. Submit one above.
                </td>
              </tr>
            )}
            {jobs.map((j) => (
              <tr key={j.id} className="border-b border-slate-800/60 hover:bg-slate-800/40">
                <td className="px-5 py-2 font-mono text-slate-200">{j.type}</td>
                <td className="px-5 py-2">
                  <span className={`rounded-full px-2.5 py-0.5 text-xs font-medium ${stateBadge[j.state]}`}>
                    {stateLabel[j.state]}
                  </span>
                </td>
                <td className="px-5 py-2 tabular-nums text-slate-300">
                  {j.attempts}/{j.maxRetries + 1}
                </td>
                <td className="px-5 py-2 tabular-nums text-slate-300">{j.priority}</td>
                <td className="px-5 py-2 text-slate-400">{timeAgo(j.updatedAt)}</td>
                <td className="max-w-[220px] truncate px-5 py-2 text-red-400" title={j.lastError ?? ""}>
                  {j.lastError ?? ""}
                </td>
                <td className="px-5 py-2 text-right">
                  {CANCELLABLE.includes(j.state) && (
                    <button
                      onClick={() => handleCancel(j.id)}
                      disabled={cancelling === j.id}
                      className="rounded-md bg-slate-800 px-2.5 py-1 text-xs text-slate-300 hover:bg-red-700 hover:text-white disabled:opacity-50"
                    >
                      Cancel
                    </button>
                  )}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>
    </div>
  );
}
