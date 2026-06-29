import type { JobState } from "./api";

// Tailwind classes for each job state's badge. Greens for success, reds for
// terminal failure, amber for in-between, blue for active work.
export const stateBadge: Record<JobState, string> = {
  pending: "bg-slate-700 text-slate-200",
  queued: "bg-slate-600 text-slate-100",
  running: "bg-blue-600 text-white",
  completed: "bg-emerald-600 text-white",
  failed: "bg-orange-600 text-white",
  retrying: "bg-amber-500 text-black",
  dead_letter: "bg-red-700 text-white",
  cancelled: "bg-zinc-600 text-zinc-200",
};

// Human label (the API uses dead_letter; show it nicely).
export const stateLabel: Record<JobState, string> = {
  pending: "Pending",
  queued: "Queued",
  running: "Running",
  completed: "Completed",
  failed: "Failed",
  retrying: "Retrying",
  dead_letter: "Dead letter",
  cancelled: "Cancelled",
};

// Compact "5s ago" / "3m ago" relative time.
export function timeAgo(iso: string): string {
  const diff = Date.now() - new Date(iso).getTime();
  const s = Math.max(0, Math.round(diff / 1000));
  if (s < 60) return `${s}s ago`;
  const m = Math.round(s / 60);
  if (m < 60) return `${m}m ago`;
  const h = Math.round(m / 60);
  if (h < 24) return `${h}h ago`;
  return `${Math.round(h / 24)}d ago`;
}
