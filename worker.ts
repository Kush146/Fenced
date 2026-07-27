// worker.ts -- claim, heartbeat, ledger, external call, fenced terminal write.
// The fencing token (Section D): jobs.epoch increments on every transfer of ownership -- once when a
// worker claims, again whenever the reaper takes the job from a presumed-dead owner. A worker captures
// epoch in its claiming transaction, never refreshes it, and carries `AND epoch = <captured>` on every
// later write. That one predicate is the whole zombie defence: a frozen worker cannot know it was
// reclaimed, but it also cannot corrupt anything, because its UPDATE matches 0 rows. No locks, no
// leases to renew at write time, no consensus -- the database's own row state is the arbiter.
// Incrementing on claim (not only on reclaim) is what makes epoch a fencing token rather than a
// reclaim counter: every grant of ownership is uniquely numbered.
// This file never computes a timestamp (Section C), never lets a fencing failure escape the job
// pipeline, and never fires the external call without a committed ledger reservation (Section F).

import { randomBytes } from 'node:crypto';
import * as os from 'node:os';
import { config, describeDatabaseTarget } from './config';
import { assertConnectivity, closePool, withTransaction, workerPool } from './db';
import { SideEffectDeferredError, backoffSeconds, classifyError, isAbortError } from './errors';
import { GENERIC_TASK_TYPE, handleJob, type SideEffectFn } from './handler';
import { createLogger, serializeError, startTimer, type Logger } from './logger';
import { deriveLedgerKey, finalizeSideEffect, leaveSideEffectInDoubt, reserveSideEffect } from './ledger';
import type { ClaimedJob, ClaimedJobRow, SideEffectOutcome } from './types';

// Worker identity. The pid is embedded so the crash test can `kill -STOP` the exact owner straight
// from jobs.claimed_by. That column is VARCHAR(255), so the value is truncated defensively.
const workerId = `${os.hostname()}#pid${process.pid}#${randomBytes(3).toString('hex')}`.slice(0, 255);

const log = createLogger('worker', { worker_id: workerId });

// --- SQL -------------------------------------------------------------------

// Candidate selection. FOR UPDATE SKIP LOCKED is what makes N workers safe against one another: rows
// locked by another claimer are skipped, not waited on, so no two workers ever get the same job.
// ORDER BY created_at keeps it FIFO; available_at <= NOW() enforces backoff on the database's clock.
const SELECT_CANDIDATE_SQL = `
  SELECT id
  FROM jobs
  WHERE status = 'pending'
    AND available_at <= NOW()
  ORDER BY created_at
  LIMIT 1
  FOR UPDATE SKIP LOCKED
`;

// The claim. Same transaction as the SELECT, so the status flip, attempt increment, ownership stamp,
// first heartbeat and epoch bump are one atomic step -- there is no instant where a job is
// `processing` without an owner, or owned without a heartbeat.
const CLAIM_SQL = `
  UPDATE jobs
  SET status = 'processing',
      epoch = epoch + 1,
      attempts = attempts + 1,
      claimed_by = $2,
      claimed_at = NOW(),
      last_heartbeat_at = NOW(),
      updated_at = NOW()
  WHERE id = $1
    AND status = 'pending'
  RETURNING id, idempotency_key, task_type, payload, epoch, attempts, max_attempts
`;

// Heartbeat, fenced like every other write: a reclaimed worker must not be able to keep a row looking
// alive, or it would starve the legitimate new owner of the reaper's protection.
const HEARTBEAT_SQL = `
  UPDATE jobs
  SET last_heartbeat_at = NOW(),
      updated_at = NOW()
  WHERE id = $1
    AND epoch = $2
    AND claimed_by = $3
    AND status = 'processing'
  RETURNING epoch
`;

/** Terminal success. `claimed_by` is intentionally left in place for forensics. */
const MARK_DONE_SQL = `
  UPDATE jobs
  SET status = 'done',
      updated_at = NOW()
  WHERE id = $1
    AND epoch = $2
  RETURNING id
`;

const MARK_DEAD_LETTER_SQL = `
  UPDATE jobs
  SET status = 'dead_letter',
      updated_at = NOW()
  WHERE id = $1
    AND epoch = $2
  RETURNING id
`;

// Non-terminal release. available_at is anchored to the database's NOW() and offset by a duration the
// app supplies in seconds -- never a timestamp (Section C). $4 refunds the attempt the claim consumed:
// a deferral or shutdown did no work, and charging it would dead-letter healthy jobs during a deploy.
const RELEASE_SQL = `
  UPDATE jobs
  SET status = 'pending',
      available_at = NOW() + ($3::int * INTERVAL '1 second'),
      attempts = GREATEST(0, attempts - $4::int),
      claimed_by = NULL,
      claimed_at = NULL,
      last_heartbeat_at = NULL,
      updated_at = NOW()
  WHERE id = $1
    AND epoch = $2
  RETURNING attempts, available_at
`;

/** Read-only forensics for the zombie log line. */
const INSPECT_JOB_SQL = `
  SELECT epoch, status, claimed_by
  FROM jobs
  WHERE id = $1
`;

// --- process lifecycle -----------------------------------------------------

const shutdownController = new AbortController();
let shuttingDown = false;
let drainTimer: NodeJS.Timeout | undefined;
let wakeFromIdle: (() => void) | null = null;

/** Sleep that a shutdown signal can cut short, so SIGTERM feels instant. */
function idle(ms: number): Promise<void> {
  return new Promise<void>((resolve) => {
    const timer = setTimeout(() => {
      wakeFromIdle = null;
      resolve();
    }, ms);
    wakeFromIdle = () => {
      clearTimeout(timer);
      wakeFromIdle = null;
      resolve();
    };
  });
}

function requestShutdown(reason: string): void {
  if (shuttingDown) {
    log.warn('second shutdown signal; exiting now', { reason });
    process.exit(130);
  }
  shuttingDown = true;
  log.info('shutdown requested; will stop claiming new jobs', {
    reason,
    drain_ms: config.worker.shutdownDrainMs,
  });
  // Let the in-flight job finish, then cancel it; a cancelled job is released with its attempt refunded.
  drainTimer = setTimeout(() => {
    log.warn('drain deadline reached; cancelling in-flight work');
    shutdownController.abort();
  }, config.worker.shutdownDrainMs);
  drainTimer.unref();
  wakeFromIdle?.();
}

// --- claiming --------------------------------------------------------------

async function claimNextJob(): Promise<ClaimedJob | null> {
  return withTransaction(workerPool, async (client): Promise<ClaimedJob | null> => {
    const candidate = await client.query<{ id: string }>(SELECT_CANDIDATE_SQL);
    const candidateId = candidate.rows[0]?.id;
    if (candidateId === undefined) return null;

    const claimed = await client.query<ClaimedJobRow>(CLAIM_SQL, [candidateId, workerId]);
    const row = claimed.rows[0];
    if (!row) {
      // Unreachable while we hold the row lock, but rolling back beats fabricating ownership.
      log.warn('claim update matched no row; abandoning candidate', { job_id: candidateId });
      return null;
    }

    return {
      id: row.id,
      idempotencyKey: row.idempotency_key,
      taskType: row.task_type,
      payload: row.payload,
      epoch: row.epoch,
      attempts: row.attempts,
      maxAttempts: row.max_attempts,
      claimedBy: workerId,
    };
  });
}

// --- heartbeat -------------------------------------------------------------

interface Heartbeat {
  stop(): void;
  /** True once a fenced heartbeat has been rejected. */
  ownershipLost(): boolean;
}

// Non-blocking heartbeat (Section D): an event-loop timer, never awaited by the job pipeline,
// single-flighted so a slow database cannot stack beats. When a beat is fenced out we record it and
// stop beating, but deliberately do NOT cancel the handler: Section F requires the ledger to be
// consulted regardless of epoch state, and the ledger is what actually prevents a duplicate effect.
function startHeartbeat(job: ClaimedJob, jobLog: Logger): Heartbeat {
  let lost = false;
  let inFlight = false;

  const timer = setInterval(() => {
    if (inFlight || lost) return;
    inFlight = true;
    void (async () => {
      try {
        const result = await workerPool.query(HEARTBEAT_SQL, [job.id, job.epoch, job.claimedBy]);
        if (result.rowCount === 0) {
          lost = true;
          clearInterval(timer);
          jobLog.warn('heartbeat fenced out: this worker no longer owns the job', {
            held_epoch: job.epoch,
            note: 'continuing to the ledger-guarded side-effect boundary; the terminal write will be fenced',
          });
          return;
        }
        jobLog.debug('heartbeat ok', { held_epoch: job.epoch });
      } catch (err) {
        // A failed beat proves nothing. Keep going; the reaper's window is the backstop.
        jobLog.warn('heartbeat write failed; retrying on the next tick', { err: serializeError(err) });
      } finally {
        inFlight = false;
      }
    })();
  }, config.worker.heartbeatIntervalMs);

  return {
    stop: () => clearInterval(timer),
    ownershipLost: () => lost,
  };
}

// --- fenced writes ---------------------------------------------------------

type WriteOutcome = 'applied' | 'fenced' | 'failed';

// Every post-claim write to `jobs` goes through here, so the fencing predicate cannot be forgotten at
// a call site. Returns 'fenced' rather than throwing when the token is stale (Section D: a zombie
// exits its handler cleanly, it does not blow up the process).
async function fencedWrite(
  job: ClaimedJob,
  jobLog: Logger,
  intent: string,
  sql: string,
  /** Parameters from $3 onwards. $1 and $2 are always the id and the token. */
  extraParams: readonly unknown[] = [],
): Promise<WriteOutcome> {
  try {
    const result = await workerPool.query(sql, [job.id, job.epoch, ...extraParams]);
    if ((result.rowCount ?? 0) > 0) {
      jobLog.debug('fenced write applied', { intent, held_epoch: job.epoch, row: result.rows[0] ?? null });
      return 'applied';
    }

    // 0 rows: the row exists (we claimed it) but no longer matches our epoch.
    let actual: { epoch: number; status: string; claimed_by: string | null } | undefined;
    try {
      const inspected = await workerPool.query<{ epoch: number; status: string; claimed_by: string | null }>(
        INSPECT_JOB_SQL,
        [job.id],
      );
      actual = inspected.rows[0];
    } catch (inspectErr) {
      jobLog.debug('could not read current row state for forensics', { err: serializeError(inspectErr) });
    }

    // The exact phrase the crash test greps for.
    jobLog.warn('Zombie Worker Detected', {
      event: 'zombie_worker_detected',
      intent,
      held_epoch: job.epoch,
      actual_epoch: actual?.epoch ?? null,
      actual_status: actual?.status ?? null,
      actual_owner: actual?.claimed_by ?? null,
      action: 'discarding result; this worker was reclaimed while it was not looking',
    });
    return 'fenced';
  } catch (err) {
    // Infrastructure failure, not a fencing failure: the job stays `processing` for the reaper.
    jobLog.error('fenced write failed; leaving the job for the reaper', {
      intent,
      held_epoch: job.epoch,
      err: serializeError(err),
    });
    return 'failed';
  }
}

function markDone(job: ClaimedJob, jobLog: Logger): Promise<WriteOutcome> {
  return fencedWrite(job, jobLog, 'mark_done', MARK_DONE_SQL);
}

function markDeadLetter(job: ClaimedJob, jobLog: Logger, reason: string): Promise<WriteOutcome> {
  // The fixed schema has no `last_error` column, so the reason goes to the log, not the row.
  jobLog.error('routing job to dead_letter', { reason, attempt: job.attempts, max_attempts: job.maxAttempts });
  return fencedWrite(job, jobLog, 'mark_dead_letter', MARK_DEAD_LETTER_SQL);
}

function releaseForRetry(
  job: ClaimedJob,
  jobLog: Logger,
  args: { delaySeconds: number; refundAttempt: boolean; reason: string },
): Promise<WriteOutcome> {
  jobLog.info('releasing job back to the queue', {
    reason: args.reason,
    retry_in_seconds: args.delaySeconds,
    refund_attempt: args.refundAttempt,
  });
  return fencedWrite(job, jobLog, 'release_for_retry', RELEASE_SQL, [
    args.delaySeconds,
    args.refundAttempt ? 1 : 0,
  ]);
}

// --- the side-effect boundary ---------------------------------------------

interface AttemptState {
  /** Set when the ledger row was left `attempting` after an ambiguous failure. */
  ledgerInDoubt: boolean;
}

// Builds the performSideEffect capability handed to the handler. Order, strictly (Section F):
// 1. reserve the ledger row as `attempting` -- own transaction, committed before step 2, never
//    conditional on the epoch; 2. fire the call with the key every attempt of this job will use;
// 3. record the outcome. The later fencing check protects our own row state and substitutes for none of this.
function makeSideEffectRunner(job: ClaimedJob, jobLog: Logger, state: AttemptState) {
  const ledgerKey = deriveLedgerKey(job.idempotencyKey);
  const ledgerLog = jobLog.child({ ledger_key: ledgerKey });

  return async function performSideEffect(fn: SideEffectFn): Promise<SideEffectOutcome> {
    const decision = await reserveSideEffect(workerPool, { ledgerKey, jobId: job.id, log: ledgerLog });

    if (decision.kind === 'skip') {
      return { performed: false, externalProviderId: decision.externalProviderId };
    }
    if (decision.kind === 'defer') {
      throw new SideEffectDeferredError(decision.inDoubtForSeconds);
    }

    ledgerLog.info('ledger reservation committed; external call may fire', {
      prior_ledger_status: decision.priorStatus,
    });

    let result: { externalProviderId?: string | null };
    try {
      result = await fn({
        // Stable across attempts, epochs and workers, which is what lets a real provider dedupe.
        providerIdempotencyKey: ledgerKey,
        signal: shutdownController.signal,
        log: ledgerLog,
      });
    } catch (err) {
      const verdict = classifyError(err);
      if (verdict.effectStatus === 'definitely_not_applied') {
        try {
          await finalizeSideEffect(workerPool, { ledgerKey, status: 'failed', log: ledgerLog });
        } catch (finalizeErr) {
          state.ledgerInDoubt = true;
          ledgerLog.error('could not record the ledger failure', { err: serializeError(finalizeErr) });
        }
      } else {
        state.ledgerInDoubt = true;
        leaveSideEffectInDoubt({ ledgerKey, reason: verdict.reason, log: ledgerLog });
      }
      throw err;
    }

    const externalProviderId = result.externalProviderId ?? null;
    try {
      await finalizeSideEffect(workerPool, {
        ledgerKey,
        status: 'success',
        externalProviderId,
        log: ledgerLog,
      });
    } catch (err) {
      // Worst case here: the effect definitely happened but we could not write that down. Leave the
      // row in doubt and be loud -- a later attempt re-fires only under the same provider key.
      state.ledgerInDoubt = true;
      ledgerLog.error('external call succeeded but the ledger could not be finalized', {
        external_provider_id: externalProviderId,
        needs_reconciliation: true,
        err: serializeError(err),
      });
    }

    return { performed: true, externalProviderId };
  };
}

// --- the job pipeline ------------------------------------------------------

/** Guaranteed not to throw. The polling loop must never need a try/catch. */
async function processJob(job: ClaimedJob): Promise<void> {
  const jobLog = log.child({
    job_id: job.id,
    fencing_token: job.epoch,
    attempt: job.attempts,
    max_attempts: job.maxAttempts,
  });

  try {
    await runJob(job, jobLog);
  } catch (err) {
    // Belt and braces: nothing below should be able to get here.
    jobLog.error('unexpected error escaped the job pipeline; leaving the job for the reaper', {
      err: serializeError(err),
    });
  }
}

async function runJob(job: ClaimedJob, jobLog: Logger): Promise<void> {
  jobLog.info('claimed job', {
    idempotency_key: job.idempotencyKey,
    task_type: job.taskType,
  });

  // The claim already consumed an attempt, so a job that keeps killing its owner eventually arrives
  // with nothing left. Dead-letter before doing any work rather than looping forever.
  if (job.attempts > job.maxAttempts) {
    await markDeadLetter(job, jobLog, 'attempts_exhausted_before_execution');
    return;
  }

  if (job.taskType !== GENERIC_TASK_TYPE) {
    await markDeadLetter(job, jobLog, `no_handler_registered_for_task_type:${job.taskType}`);
    return;
  }

  const state: AttemptState = { ledgerInDoubt: false };
  const heartbeat = startHeartbeat(job, jobLog);
  const elapsed = startTimer();

  try {
    const result = await handleJob({
      job,
      log: jobLog,
      // Cancellation is wired to shutdown only -- never to epoch loss.
      signal: shutdownController.signal,
      performSideEffect: makeSideEffectRunner(job, jobLog, state),
    });

    const outcome = await markDone(job, jobLog);
    if (outcome === 'applied') {
      jobLog.info('job completed', { duration_ms: elapsed(), ...result.summary });
    } else if (outcome === 'fenced') {
      // The crash-test terminus for Worker A: the work product is dropped because another worker
      // already owns this job's outcome.
      jobLog.warn('discarding completed work: another epoch owns this job now', {
        duration_ms: elapsed(),
        ownership_known_lost_since_heartbeat: heartbeat.ownershipLost(),
        ...result.summary,
      });
    }
  } catch (err) {
    await handleFailure(job, jobLog, err, state, heartbeat, elapsed());
  } finally {
    heartbeat.stop();
  }
}

async function handleFailure(
  job: ClaimedJob,
  jobLog: Logger,
  err: unknown,
  state: AttemptState,
  heartbeat: Heartbeat,
  durationMs: number,
): Promise<void> {
  // Not a failure: the ledger refused to race an in-doubt attempt.
  if (err instanceof SideEffectDeferredError) {
    const waitFor = Math.max(1, config.ledger.takeoverAfterSeconds - err.inDoubtForSeconds + 5);
    jobLog.warn('side effect deferred; a prior attempt is still in doubt', {
      in_doubt_for_seconds: err.inDoubtForSeconds,
      retry_in_seconds: waitFor,
    });
    await releaseForRetry(job, jobLog, {
      delaySeconds: waitFor,
      refundAttempt: true,
      reason: 'prior_attempt_in_doubt',
    });
    return;
  }

  // Not a failure either: we cancelled the work ourselves to shut down.
  if (isAbortError(err) && shuttingDown) {
    jobLog.warn('job cancelled by shutdown; releasing it immediately', { duration_ms: durationMs });
    await releaseForRetry(job, jobLog, { delaySeconds: 1, refundAttempt: true, reason: 'worker_shutdown' });
    return;
  }

  const verdict = classifyError(err);
  jobLog.error('job attempt failed', {
    classification: verdict.classification,
    effect_status: verdict.effectStatus,
    reason: verdict.reason,
    status_code: verdict.statusCode ?? null,
    duration_ms: durationMs,
    ownership_known_lost_since_heartbeat: heartbeat.ownershipLost(),
    err: serializeError(err),
  });

  // Section F: fatal errors bypass the attempt budget entirely.
  if (verdict.classification === 'fatal') {
    await markDeadLetter(job, jobLog, `fatal:${verdict.reason}`);
    return;
  }

  if (job.attempts >= job.maxAttempts) {
    await markDeadLetter(job, jobLog, `transient_but_attempts_exhausted:${verdict.reason}`);
    return;
  }

  let delaySeconds = backoffSeconds(job.attempts, config.backoff);
  if (state.ledgerInDoubt) {
    // No point waking up before the ledger will even let us try again.
    delaySeconds = Math.max(delaySeconds, config.ledger.takeoverAfterSeconds + 5);
    jobLog.warn('extending backoff to clear the in-doubt window', { retry_in_seconds: delaySeconds });
  }

  await releaseForRetry(job, jobLog, { delaySeconds, refundAttempt: false, reason: verdict.reason });
}

// --- main ------------------------------------------------------------------

async function main(): Promise<void> {
  log.info('worker starting', {
    pid: process.pid,
    database: describeDatabaseTarget(),
    pool_max: config.worker.poolMax,
    poll_interval_ms: config.worker.pollIntervalMs,
    heartbeat_interval_ms: config.worker.heartbeatIntervalMs,
  });
  log.info(`crash test: freeze this worker with "kill -STOP ${process.pid}", resume with "kill -CONT ${process.pid}"`);

  await assertConnectivity(workerPool);

  let consecutiveClaimFailures = 0;

  while (!shuttingDown) {
    let job: ClaimedJob | null = null;

    try {
      job = await claimNextJob();
      consecutiveClaimFailures = 0;
    } catch (err) {
      consecutiveClaimFailures += 1;
      const waitSeconds = backoffSeconds(consecutiveClaimFailures, { baseSeconds: 1, factor: 2, maxSeconds: 30 });
      log.error('claim failed; backing off', {
        consecutive_failures: consecutiveClaimFailures,
        retry_in_seconds: waitSeconds,
        err: serializeError(err),
      });
      await idle(waitSeconds * 1_000);
      continue;
    }

    if (job === null) {
      await idle(config.worker.pollIntervalMs + Math.floor(Math.random() * (config.worker.pollJitterMs + 1)));
      continue;
    }

    await processJob(job);
  }

  if (drainTimer !== undefined) clearTimeout(drainTimer);
  await closePool(workerPool, 'worker');
  log.info('worker stopped cleanly');
}

for (const signalName of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signalName, () => requestShutdown(signalName));
}

// Safety nets (Section D: a job-level failure must not take the process down). An unhandled rejection
// keeps the worker up, since the pipeline guards every await and the blast radius is one job. An
// uncaught exception leaves unknown state, so we drain, exit non-zero, and let the reaper recover work.
process.on('unhandledRejection', (reason) => {
  log.error('unhandled promise rejection; worker stays up', { err: serializeError(reason) });
});

process.on('uncaughtException', (err) => {
  log.error('uncaught exception; draining and exiting', { err: serializeError(err) });
  process.exitCode = 1;
  requestShutdown('uncaughtException');
});

void (async () => {
  try {
    await main();
  } catch (err) {
    log.error('worker terminated abnormally', { err: serializeError(err) });
    process.exitCode = 1;
    await closePool(workerPool, 'worker');
  }
})();
