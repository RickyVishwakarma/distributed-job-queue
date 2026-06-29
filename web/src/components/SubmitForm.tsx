import { useState } from "react";
import { submitJob } from "../lib/api";

const JOB_TYPES = [
  { value: "echo", hint: "succeeds instantly, returns its payload" },
  { value: "sleep", hint: "runs for N milliseconds, then succeeds" },
  { value: "flaky", hint: "fails ~half the time, so you can watch retries" },
  { value: "fail", hint: "always fails — watch it retry then dead-letter" },
];

interface Props {
  onSubmitted: () => void;
}

// The "do something" panel: pick a job type and options, hit submit, and the
// job shows up in the table within a second or two.
export default function SubmitForm({ onSubmitted }: Props) {
  const [type, setType] = useState("echo");
  const [priority, setPriority] = useState(5);
  const [maxRetries, setMaxRetries] = useState(2);
  const [delaySeconds, setDelaySeconds] = useState(0);
  const [sleepMs, setSleepMs] = useState(1000);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const hint = JOB_TYPES.find((t) => t.value === type)?.hint ?? "";

  async function handleSubmit(e: React.FormEvent) {
    e.preventDefault();
    setBusy(true);
    setError(null);
    try {
      await submitJob({
        type,
        priority,
        maxRetries,
        delaySeconds,
        payload: type === "sleep" ? { ms: sleepMs } : {},
      });
      onSubmitted();
    } catch (err) {
      setError(err instanceof Error ? err.message : "submit failed");
    } finally {
      setBusy(false);
    }
  }

  const field = "rounded-lg border border-slate-700 bg-slate-800 px-3 py-2 text-slate-100 outline-none focus:border-blue-500";
  const labelCls = "flex flex-col gap-1 text-sm text-slate-400";

  return (
    <form
      onSubmit={handleSubmit}
      className="rounded-xl border border-slate-800 bg-slate-900 p-5"
    >
      <h2 className="mb-4 text-lg font-semibold text-slate-100">Submit a job</h2>

      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-5">
        <label className={labelCls}>
          Type
          <select className={field} value={type} onChange={(e) => setType(e.target.value)}>
            {JOB_TYPES.map((t) => (
              <option key={t.value} value={t.value}>
                {t.value}
              </option>
            ))}
          </select>
        </label>

        <label className={labelCls}>
          Priority (0–9)
          <input
            className={field}
            type="number"
            min={0}
            max={9}
            value={priority}
            onChange={(e) => setPriority(Number(e.target.value))}
          />
        </label>

        <label className={labelCls}>
          Max retries
          <input
            className={field}
            type="number"
            min={0}
            value={maxRetries}
            onChange={(e) => setMaxRetries(Number(e.target.value))}
          />
        </label>

        <label className={labelCls}>
          Delay (seconds)
          <input
            className={field}
            type="number"
            min={0}
            value={delaySeconds}
            onChange={(e) => setDelaySeconds(Number(e.target.value))}
          />
        </label>

        {type === "sleep" ? (
          <label className={labelCls}>
            Duration (ms)
            <input
              className={field}
              type="number"
              min={0}
              value={sleepMs}
              onChange={(e) => setSleepMs(Number(e.target.value))}
            />
          </label>
        ) : (
          <div className="hidden lg:block" />
        )}
      </div>

      <div className="mt-4 flex items-center gap-4">
        <button
          type="submit"
          disabled={busy}
          className="rounded-lg bg-blue-600 px-5 py-2 font-medium text-white hover:bg-blue-500 disabled:opacity-50"
        >
          {busy ? "Submitting…" : "Submit job"}
        </button>
        <span className="text-sm text-slate-500">{hint}</span>
      </div>

      {error && <p className="mt-3 text-sm text-red-400">{error}</p>}
    </form>
  );
}
