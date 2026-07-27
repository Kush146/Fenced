// reaper.ts -- the liveness authority.
// A worker cannot be trusted to report its own death: a SIGSTOP'd process, a panicked box or an
// evicted container never runs an "I'm dying" handler. Something outside the worker must decide a
// claim has gone cold, on a clock neither worker controls -- here, NOW() - last_heartbeat_at.
// Why one statement (Section E): SELECT-then-UPDATE races badly. Two reapers can both bump the epoch,
// or a heartbeat can land between the read and the write and steal a job from a worker that was alive.
// One UPDATE ... RETURNING evaluates the predicate and reclaims under a single row lock, so the epoch
// advances exactly once per genuinely-cold claim and multiple reaper copies are safe.
// `epoch = epoch + 1` is the instant the old owner becomes a zombie: nothing is signalled and no lock
// is revoked, its token simply stops matching and every write it attempts affects 0 rows.

import { config, describeDatabaseTarget } from './config';
import { assertConnectivity, closePool, workerPool } from './db';
import { createLogger, serializeError, startTimer } from './logger';
import type { ReclaimedJob } from './types';

const log = createLogger('reaper');

// The reclaim: one statement, no SELECT, no transaction block -- a single UPDATE is already atomic.
// Deviations from the spec's statement are additive only: claimed_at = NULL and updated_at = NOW() for
// hygiene, and a parameterised interval (bounds-checked in config.ts) so the window is configurable.
// The predicate, epoch bump, status reset, claimed_by release and RETURNING clause are as specified.
// last_heartbeat_at is deliberately NOT cleared: `NULL < NOW() - interval` is NULL, so a `processing`
// row with a NULL heartbeat would be invisible here forever. The claim writes status and heartbeat in
// one atomic UPDATE so that state is unreachable today -- leaving the old value keeps it unreachable.
const RECLAIM_SQL = `
  UPDATE jobs
  SET status = 'pending',
      epoch = epoch + 1,
      claimed_by = NULL,
      claimed_at = NULL,
      updated_at = NOW()
  WHERE status = 'processing'
    AND last_heartbeat_at < NOW() - ($1::int * INTERVAL '1 second')
  RETURNING id, epoch
`;

let shuttingDown = false;
let cycleTimer: NodeJS.Timeout | undefined;
let cycleInFlight = false;

async function runCycle(): Promise<void> {
  // Never let two cycles overlap: a slow database would otherwise stack them.
  if (cycleInFlight) {
    log.warn('previous reaper cycle still running; skipping this tick');
    return;
  }
  cycleInFlight = true;
  const elapsed = startTimer();

  try {
    const result = await workerPool.query<ReclaimedJob>(RECLAIM_SQL, [config.reaper.staleAfterSeconds]);
    const reclaimed = result.rows;

    if (reclaimed.length === 0) {
      log.debug('reaper cycle complete; nothing to reclaim', { duration_ms: elapsed() });
      return;
    }

    log.warn('reclaimed jobs from presumed-dead workers', {
      count: reclaimed.length,
      stale_after_seconds: config.reaper.staleAfterSeconds,
      duration_ms: elapsed(),
    });

    for (const job of reclaimed) {
      // The new epoch is where the next claimer starts; anyone holding an older token is fenced out.
      log.warn('job reclaimed; previous owner is now fenced out', {
        job_id: job.id,
        new_epoch: job.epoch,
        fenced_epoch: job.epoch - 1,
      });
    }
  } catch (err) {
    // A failed cycle is not fatal: the next tick retries, and jobs stay `processing` meanwhile --
    // which is the safe direction to fail.
    log.error('reaper cycle failed; will retry on the next tick', {
      duration_ms: elapsed(),
      err: serializeError(err),
    });
  } finally {
    cycleInFlight = false;
  }
}

/** Self-scheduling loop: the next tick is only armed once the last one is done. */
function scheduleNextCycle(): void {
  if (shuttingDown) return;
  cycleTimer = setTimeout(() => {
    void runCycle().finally(scheduleNextCycle);
  }, config.reaper.intervalMs);
}

async function main(): Promise<void> {
  log.info('reaper starting', {
    pid: process.pid,
    database: describeDatabaseTarget(),
    interval_ms: config.reaper.intervalMs,
    stale_after_seconds: config.reaper.staleAfterSeconds,
    pool_max: config.worker.poolMax,
  });

  await assertConnectivity(workerPool);

  // Run once immediately so a restart does not leave stuck jobs waiting out a full interval.
  await runCycle();
  scheduleNextCycle();
}

function shutdown(signalName: string): void {
  if (shuttingDown) return;
  shuttingDown = true;
  log.info('shutdown requested', { signal: signalName });
  if (cycleTimer !== undefined) clearTimeout(cycleTimer);
  void closePool(workerPool, 'reaper').then(() => {
    log.info('reaper stopped cleanly');
  });
}

for (const signalName of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signalName, () => shutdown(signalName));
}

process.on('unhandledRejection', (reason) => {
  log.error('unhandled promise rejection; reaper stays up', { err: serializeError(reason) });
});

void main().catch(async (err) => {
  log.error('reaper failed to start', { err: serializeError(err) });
  process.exitCode = 1;
  await closePool(workerPool, 'reaper');
});
