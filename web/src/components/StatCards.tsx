import type { Job, QueueStat, Worker } from "../lib/api";

interface Props {
  jobs: Job[];
  queues: QueueStat[];
  workers: Worker[];
}

function Card({ label, value, accent }: { label: string; value: number; accent?: string }) {
  return (
    <div className="rounded-xl border border-slate-800 bg-slate-900 px-5 py-4">
      <div className="text-sm text-slate-400">{label}</div>
      <div className={`mt-1 text-3xl font-semibold tabular-nums ${accent ?? "text-slate-100"}`}>
        {value}
      </div>
    </div>
  );
}

// Headline numbers across the top. Queue depth comes from the broker; the
// state counts are derived from the most recent jobs the table is showing.
export default function StatCards({ jobs, queues, workers }: Props) {
  const depth = queues.reduce(
    (acc, q) => {
      acc.ready += q.ready;
      acc.delayed += q.delayed;
      acc.processing += q.processing;
      return acc;
    },
    { ready: 0, delayed: 0, processing: 0 },
  );
  const count = (s: string) => jobs.filter((j) => j.state === s).length;

  return (
    <div className="grid grid-cols-2 gap-4 md:grid-cols-3 lg:grid-cols-6">
      <Card label="Workers" value={workers.length} accent="text-blue-400" />
      <Card label="Ready" value={depth.ready} />
      <Card label="Running" value={depth.processing} accent="text-blue-400" />
      <Card label="Delayed" value={depth.delayed} accent="text-amber-400" />
      <Card label="Completed" value={count("completed")} accent="text-emerald-400" />
      <Card label="Dead letter" value={count("dead_letter")} accent="text-red-400" />
    </div>
  );
}
