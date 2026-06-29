import { useCallback, useEffect, useRef, useState } from "react";
import { getQueues, getWorkers, listJobs, type Job, type QueueStat, type Worker } from "./lib/api";
import StatCards from "./components/StatCards";
import SubmitForm from "./components/SubmitForm";
import JobsTable from "./components/JobsTable";
import WorkersPanel from "./components/WorkersPanel";

const POLL_MS = 2000;

export default function App() {
  const [jobs, setJobs] = useState<Job[]>([]);
  const [queues, setQueues] = useState<QueueStat[]>([]);
  const [workers, setWorkers] = useState<Worker[]>([]);
  const [filter, setFilter] = useState("");
  const [online, setOnline] = useState(true);

  // Keep the latest filter available to the interval without re-subscribing.
  const filterRef = useRef(filter);
  filterRef.current = filter;

  const refresh = useCallback(async () => {
    try {
      const [j, q, w] = await Promise.all([
        listJobs(filterRef.current),
        getQueues(),
        getWorkers(),
      ]);
      setJobs(j);
      setQueues(q);
      setWorkers(w);
      setOnline(true);
    } catch {
      setOnline(false);
    }
  }, []);

  useEffect(() => {
    refresh();
    const id = setInterval(refresh, POLL_MS);
    return () => clearInterval(id);
  }, [refresh]);

  // Refresh immediately when the filter changes, rather than waiting a tick.
  useEffect(() => {
    refresh();
  }, [filter, refresh]);

  return (
    <div className="min-h-full bg-slate-950 text-slate-100">
      <header className="border-b border-slate-800 bg-slate-900/50">
        <div className="mx-auto flex max-w-7xl items-center justify-between px-6 py-4">
          <div>
            <h1 className="text-xl font-semibold">Distributed Job Queue</h1>
            <p className="text-sm text-slate-400">live view · refreshes every 2s</p>
          </div>
          <div className="flex items-center gap-2 text-sm">
            <span className={`h-2.5 w-2.5 rounded-full ${online ? "bg-emerald-500" : "bg-red-500"}`} />
            <span className="text-slate-400">{online ? "connected" : "disconnected"}</span>
          </div>
        </div>
      </header>

      <main className="mx-auto max-w-7xl space-y-6 px-6 py-6">
        <StatCards jobs={jobs} queues={queues} workers={workers} />
        <SubmitForm onSubmitted={refresh} />
        <div className="grid grid-cols-1 gap-6 lg:grid-cols-3">
          <div className="lg:col-span-2">
            <JobsTable jobs={jobs} filter={filter} onFilter={setFilter} onChanged={refresh} />
          </div>
          <WorkersPanel workers={workers} />
        </div>
      </main>
    </div>
  );
}
