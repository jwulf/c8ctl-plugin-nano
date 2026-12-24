// Wait for a freshly spawned engine node to answer (issue #775).
//
// The first start of a new engine version can upgrade a large read model
// before the API answers, which may take many minutes. While the process is
// alive we keep waiting (printing progress) up to a generous overall limit;
// a dead process ends the wait at once. On the limit, a live process is
// reported as still running — callers must never kill or advise stopping it.

export const DEFAULT_START_TIMEOUT_MS = 60 * 60_000; // 1 hour
export const START_PROGRESS_EVERY_MS = 30_000;

/** Parse `--start-timeout <seconds>` (0/invalid → default). */
export function resolveStartTimeoutMs(seconds) {
  const n = Number(seconds);
  if (seconds === undefined || seconds === null || seconds === '' || !Number.isFinite(n) || n <= 0) return DEFAULT_START_TIMEOUT_MS;
  return Math.round(n * 1000);
}

export function formatElapsed(ms) {
  const s = Math.max(0, Math.floor(ms / 1000));
  const m = Math.floor(s / 60);
  return m > 0 ? `${m}m ${String(s % 60).padStart(2, '0')}s` : `${s}s`;
}

/**
 * @returns {Promise<{ status: 'ready'|'exited'|'timeout', elapsedMs: number }>}
 *   'timeout' means the limit was reached while the process was still alive.
 */
export async function waitForStartup({
  probe, isAlive, timeoutMs = DEFAULT_START_TIMEOUT_MS, pollMs = 250,
  progressEveryMs = START_PROGRESS_EVERY_MS, onProgress = () => {},
  now = () => Date.now(), sleep = (ms) => new Promise((r) => setTimeout(r, ms)),
}) {
  const start = now();
  let nextProgress = start + progressEveryMs;
  for (;;) {
    if (await probe()) return { status: 'ready', elapsedMs: now() - start };
    if (!isAlive()) return { status: 'exited', elapsedMs: now() - start };
    const t = now();
    if (t - start >= timeoutMs) return { status: 'timeout', elapsedMs: t - start };
    if (t >= nextProgress) {
      onProgress(t - start);
      nextProgress = t + progressEveryMs;
    }
    await sleep(pollMs);
  }
}

/** Lines to print when the limit is reached but the process is alive. */
export function stillStartingLines({ what, pid, logFile, elapsedMs, statusCmd }) {
  return [
    `${what} (pid ${pid}) is still running but has not answered after ${formatElapsed(elapsedMs)}.`,
    'It may be upgrading its data after a new engine version (this can take many minutes on a large history). Do not stop it.',
    `Check progress with "tail -f ${logFile}" and "${statusCmd}"; raise the limit with --start-timeout <seconds>.`,
  ];
}
