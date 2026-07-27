// handler.ts -- the single generic task type, plus the mock external provider.
// Ordering is enforced by the type system, not by a comment: callMockProvider is module-private and
// only reachable from inside the callback handed to ctx.performSideEffect(), which commits the
// `attempting` ledger row first. No code path fires the call without a committed reservation.
// Payload (all optional, snake_case over HTTP): sleep_ms (work BEFORE the side effect), simulate
// (success | transient_error | fatal_error | programmer_error), target, amount_cents.

import { randomBytes } from 'node:crypto';
import { FatalError, TransientError, sleep } from './errors';
import type { Logger } from './logger';
import { startTimer } from './logger';
import type { ClaimedJob, SideEffectOutcome } from './types';

export interface SideEffectArgs {
  /** Provider-side key (e.g. Stripe's Idempotency-Key). Same for every attempt, epoch and worker. */
  readonly providerIdempotencyKey: string;
  readonly signal: AbortSignal;
  readonly log: Logger;
}

export type SideEffectFn = (args: SideEffectArgs) => Promise<{ externalProviderId?: string | null }>;

export interface JobContext {
  readonly job: ClaimedJob;
  readonly log: Logger;
  /** Aborted on process shutdown. Deliberately NOT aborted on epoch loss. */
  readonly signal: AbortSignal;
  // Reserves the ledger (own transaction, committed first), runs `fn`, records the outcome. Returns
  // performed: false when the ledger proves the effect landed; throws SideEffectDeferredError when
  // a previous attempt is still in doubt.
  performSideEffect(fn: SideEffectFn): Promise<SideEffectOutcome>;
}

export interface HandlerResult {
  readonly summary: Record<string, unknown>;
}

export const GENERIC_TASK_TYPE = 'generic';

type Simulation = 'success' | 'transient_error' | 'fatal_error' | 'programmer_error';

const SIMULATIONS: readonly Simulation[] = ['success', 'transient_error', 'fatal_error', 'programmer_error'];

interface GenericPayload {
  readonly sleepMs: number;
  readonly simulate: Simulation;
  readonly target: string;
  readonly amountCents: number;
}

const MAX_SLEEP_MS = 600_000;

// Validation failures are FATAL by construction: the payload is immutable once enqueued, so attempt
// #2 fails identically. Straight to dead_letter with no attempts burned (Section F).
function parsePayload(raw: unknown): GenericPayload {
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
    throw new FatalError('payload must be a JSON object');
  }
  const source = raw as Record<string, unknown>;

  const sleepRaw = source.sleep_ms ?? 0;
  if (typeof sleepRaw !== 'number' || !Number.isFinite(sleepRaw) || sleepRaw < 0 || sleepRaw > MAX_SLEEP_MS) {
    throw new FatalError(`payload.sleep_ms must be a number between 0 and ${MAX_SLEEP_MS}`);
  }

  const simulateRaw = source.simulate ?? 'success';
  if (typeof simulateRaw !== 'string' || !SIMULATIONS.includes(simulateRaw as Simulation)) {
    throw new FatalError(`payload.simulate must be one of ${SIMULATIONS.join(' | ')}`);
  }

  const targetRaw = source.target ?? 'acct_demo';
  if (typeof targetRaw !== 'string' || targetRaw.length === 0 || targetRaw.length > 255) {
    throw new FatalError('payload.target must be a non-empty string of at most 255 characters');
  }

  const amountRaw = source.amount_cents ?? 0;
  if (typeof amountRaw !== 'number' || !Number.isInteger(amountRaw) || amountRaw < 0) {
    throw new FatalError('payload.amount_cents must be a non-negative integer');
  }

  return {
    sleepMs: Math.trunc(sleepRaw),
    simulate: simulateRaw as Simulation,
    target: targetRaw,
    amountCents: amountRaw,
  };
}

// Stands in for a real provider SDK. The Map mimics provider-side dedup on the idempotency key, but
// it is per-process: it demonstrates the contract rather than providing it. Cross-process duplicate
// suppression in this system comes from the ledger, not from here.
const providerLedger = new Map<string, string>();

async function callMockProvider(
  args: SideEffectArgs & { payload: GenericPayload },
): Promise<{ providerId: string; deduplicatedByProvider: boolean }> {
  const { providerIdempotencyKey: key, payload, log, signal } = args;

  const existing = providerLedger.get(key);
  if (existing !== undefined) {
    log.warn('provider deduplicated the request by idempotency key', {
      external_provider_id: existing,
      layer: 'provider',
    });
    return { providerId: existing, deduplicatedByProvider: true };
  }

  const elapsed = startTimer();
  log.info('calling external provider', {
    provider_idempotency_key: key,
    simulate: payload.simulate,
    target: payload.target,
  });

  // Network latency.
  await sleep(120, signal);

  switch (payload.simulate) {
    case 'transient_error':
      // Ambiguous on purpose: a 503 may arrive after the mutation was applied.
      throw new TransientError('provider returned 503 Service Unavailable', { statusCode: 503 });
    case 'fatal_error':
      // Definitive rejection: the provider evaluated and refused the request.
      throw new FatalError('provider returned 422 Unprocessable Entity', { statusCode: 422 });
    case 'programmer_error': {
      // Simulates a genuine bug inside the handler -> classified fatal.
      const broken = undefined as unknown as { charge: () => void };
      broken.charge();
      throw new Error('unreachable');
    }
    case 'success':
      break;
  }

  const providerId = `mock_ext_${randomBytes(8).toString('hex')}`;
  providerLedger.set(key, providerId);
  log.info('external provider applied the request', {
    external_provider_id: providerId,
    duration_ms: elapsed(),
  });
  return { providerId, deduplicatedByProvider: false };
}

/** The job body. Sleeps first (the window the crash test freezes), then hits the side-effect boundary. */
export async function handleJob(ctx: JobContext): Promise<HandlerResult> {
  const payload = parsePayload(ctx.job.payload);

  if (payload.sleepMs > 0) {
    ctx.log.info('simulating work before the side effect', { sleep_ms: payload.sleepMs });
    await sleep(payload.sleepMs, ctx.signal);
    ctx.log.info('simulated work finished; entering the side-effect boundary', { sleep_ms: payload.sleepMs });
  }

  const outcome = await ctx.performSideEffect(async (args) => {
    const result = await callMockProvider({ ...args, payload });
    return { externalProviderId: result.providerId };
  });

  if (!outcome.performed) {
    // The ledger proved the effect landed. This is the branch a resumed zombie takes: no external work.
    ctx.log.warn('side effect suppressed: already performed by an earlier attempt', {
      external_provider_id: outcome.externalProviderId,
    });
    return {
      summary: {
        suppressed_by_ledger: true,
        external_provider_id: outcome.externalProviderId,
        target: payload.target,
      },
    };
  }

  return {
    summary: {
      suppressed_by_ledger: false,
      external_provider_id: outcome.externalProviderId,
      target: payload.target,
      amount_cents: payload.amountCents,
    },
  };
}
