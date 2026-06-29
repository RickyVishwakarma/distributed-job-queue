// Thin client over the queue's REST API. All paths are relative so they hit the
// same origin that serves this app; nginx (prod) or the Vite dev proxy forwards
// them to the API. That keeps CORS out of the picture entirely.

export type JobState =
  | "pending"
  | "queued"
  | "running"
  | "completed"
  | "failed"
  | "retrying"
  | "dead_letter"
  | "cancelled";

export interface Job {
  id: string;
  type: string;
  queue: string;
  priority: number;
  state: JobState;
  attempts: number;
  maxRetries: number;
  runAt: string;
  timeoutMs: number;
  lastError?: string;
  createdAt: string;
  updatedAt: string;
  payload?: unknown;
  result?: unknown;
}

export interface QueueStat {
  queue: string;
  ready: number;
  delayed: number;
  processing: number;
}

export interface Worker {
  id: string;
  hostname: string;
  queues: string[];
  concurrency: number;
  status: string;
  lastHeartbeat: string;
  registeredAt: string;
}

export interface SubmitInput {
  type: string;
  priority: number;
  maxRetries: number;
  delaySeconds: number;
  payload: Record<string, unknown>;
}

async function json<T>(res: Response): Promise<T> {
  if (!res.ok) {
    const text = await res.text().catch(() => "");
    throw new Error(text || `${res.status} ${res.statusText}`);
  }
  return res.json() as Promise<T>;
}

export async function listJobs(state?: string, limit = 100): Promise<Job[]> {
  const params = new URLSearchParams({ limit: String(limit) });
  if (state) params.set("state", state);
  const data = await json<{ jobs: Job[] }>(await fetch(`/v1/jobs?${params}`));
  return data.jobs ?? [];
}

export async function getQueues(): Promise<QueueStat[]> {
  const data = await json<{ queues: QueueStat[] }>(await fetch(`/v1/queues`));
  return data.queues ?? [];
}

export async function getWorkers(): Promise<Worker[]> {
  const data = await json<{ workers: Worker[] }>(await fetch(`/v1/workers`));
  return data.workers ?? [];
}

export async function submitJob(input: SubmitInput): Promise<Job> {
  return json<Job>(
    await fetch(`/v1/jobs`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(input),
    }),
  );
}

export async function cancelJob(id: string): Promise<void> {
  const res = await fetch(`/v1/jobs/${id}`, { method: "DELETE" });
  if (!res.ok) throw new Error(`${res.status} ${res.statusText}`);
}
