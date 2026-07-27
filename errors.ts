// errors.ts -- failure taxonomy and retry policy, on two independent axes.
// classification: transient -> retry with backoff; fatal -> dead_letter now, ignoring attempts left.
// effectStatus: definitely_not_applied -> provider rejected it, ledger closes as `failed`, safe to
// re-fire later; in_doubt -> timeout/reset/5xx, may already have applied, so the ledger stays
// `attempting`. Collapsing the second axis into the first is how a network blip becomes a double charge.

export type Classification = 'transient' | 'fatal';
export type EffectStatus = 'definitely_not_applied' | 'in_doubt';

export interface ErrorVerdict {
  classification: Classification;
  effectStatus: EffectStatus;
  /** Short machine-readable reason, safe to log and to use in metrics. */
  reason: string;
  statusCode?: number;
}

interface FenceErrorOptions {
  cause?: unknown;
  statusCode?: number;
  /** Overrides the default effect status for this error. */
  effectStatus?: EffectStatus;
}

/** Retry me later: infrastructure hiccup, throttling, or provider outage. */
export class TransientError extends Error {
  override readonly name = 'TransientError';
  readonly statusCode?: number;
  readonly effectStatus: EffectStatus;

  constructor(message: string, options: FenceErrorOptions = {}) {
    super(message, options.cause !== undefined ? { cause: options.cause } : undefined);
    if (options.statusCode !== undefined) this.statusCode = options.statusCode;
    // Ambiguous by default: we cannot know if the provider applied it before the connection died.
    this.effectStatus = options.effectStatus ?? 'in_doubt';
  }
}

/** Do not retry me: the request itself is wrong, or the code is broken. */
export class FatalError extends Error {
  override readonly name = 'FatalError';
  readonly statusCode?: number;
  readonly effectStatus: EffectStatus;

  constructor(message: string, options: FenceErrorOptions = {}) {
    super(message, options.cause !== undefined ? { cause: options.cause } : undefined);
    if (options.statusCode !== undefined) this.statusCode = options.statusCode;
    this.effectStatus = options.effectStatus ?? 'definitely_not_applied';
  }
}

/** Control flow, not failure: the ledger refused to race an in-doubt attempt. No attempt consumed. */
export class SideEffectDeferredError extends Error {
  override readonly name = 'SideEffectDeferredError';
  constructor(readonly inDoubtForSeconds: number) {
    super(`side effect deferred: a prior attempt has been in doubt for ${inDoubtForSeconds}s`);
  }
}

/** Cooperative cancellation (process shutdown). */
export function isAbortError(err: unknown): boolean {
  if (typeof err !== 'object' || err === null) return false;
  const candidate = err as { name?: unknown; code?: unknown };
  return candidate.name === 'AbortError' || candidate.code === 'ABORT_ERR';
}

function abortError(): Error {
  const err = new Error('operation aborted');
  err.name = 'AbortError';
  (err as unknown as { code: string }).code = 'ABORT_ERR';
  return err;
}

// Cancellable sleep: measures a duration, never reads the clock. A SIGSTOP'd process runs no timers,
// so on SIGCONT the overdue timer fires immediately -- exactly how a resumed zombie behaves.
export function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.reject(abortError());
  if (ms <= 0) return Promise.resolve();

  return new Promise<void>((resolve, reject) => {
    let timer: NodeJS.Timeout | undefined;
    const onAbort = (): void => {
      if (timer !== undefined) clearTimeout(timer);
      reject(abortError());
    };
    timer = setTimeout(() => {
      signal?.removeEventListener('abort', onAbort);
      resolve();
    }, ms);
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

/** Bugs in our own code. Retrying identical inputs reproduces them exactly. */
const PROGRAMMER_ERRORS = new Set(['TypeError', 'RangeError', 'ReferenceError', 'SyntaxError', 'EvalError']);

/** Sockets and DNS: assume the world is flaky, not broken. */
const TRANSIENT_SYSCALL_CODES = new Set([
  'ECONNRESET',
  'ECONNREFUSED',
  'ECONNABORTED',
  'EHOSTUNREACH',
  'ENETUNREACH',
  'ENETDOWN',
  'ENOTFOUND',
  'EAI_AGAIN',
  'EPIPE',
  'ETIMEDOUT',
  'ESOCKETTIMEDOUT',
  'UND_ERR_CONNECT_TIMEOUT',
  'UND_ERR_HEADERS_TIMEOUT',
  'UND_ERR_SOCKET',
]);

/** Retryable SQLSTATEs: connection loss, serialization conflicts, deadlocks, resource exhaustion. */
const TRANSIENT_PG_CODES = new Set([
  '40001', // serialization_failure
  '40P01', // deadlock_detected
  '53100', // disk_full
  '53200', // out_of_memory
  '53300', // too_many_connections
  '55P03', // lock_not_available
  '57014', // query_canceled (our statement_timeout)
  '57P01', // admin_shutdown
  '57P02', // crash_shutdown
  '57P03', // cannot_connect_now
  '58030', // io_error
  'XX000', // internal_error (usually a failover artefact)
]);

function statusCodeOf(err: object): number | undefined {
  const candidate = err as Record<string, unknown>;
  for (const key of ['statusCode', 'status']) {
    const value = candidate[key];
    if (typeof value === 'number' && Number.isFinite(value)) return value;
  }
  const response = candidate.response;
  if (typeof response === 'object' && response !== null) {
    const status = (response as Record<string, unknown>).status;
    if (typeof status === 'number' && Number.isFinite(status)) return status;
  }
  return undefined;
}

// Unknown errors default to transient: the attempt counter still bounds them, so an unrecognised
// blip degrades to "tried 3 times then dead-lettered" rather than "dropped on the first hiccup".
export function classifyError(err: unknown): ErrorVerdict {
  if (err instanceof TransientError) {
    const verdict: ErrorVerdict = {
      classification: 'transient',
      effectStatus: err.effectStatus,
      reason: 'declared_transient',
    };
    if (err.statusCode !== undefined) verdict.statusCode = err.statusCode;
    return verdict;
  }

  if (err instanceof FatalError) {
    const verdict: ErrorVerdict = {
      classification: 'fatal',
      effectStatus: err.effectStatus,
      reason: 'declared_fatal',
    };
    if (err.statusCode !== undefined) verdict.statusCode = err.statusCode;
    return verdict;
  }

  if (isAbortError(err)) {
    // We cancelled it ourselves, before or during the call.
    return { classification: 'transient', effectStatus: 'in_doubt', reason: 'aborted' };
  }

  if (typeof err !== 'object' || err === null) {
    return { classification: 'transient', effectStatus: 'in_doubt', reason: 'non_error_thrown' };
  }

  const name = (err as { name?: unknown }).name;
  if (typeof name === 'string' && PROGRAMMER_ERRORS.has(name)) {
    // A bug in the handler. No amount of retrying fixes a TypeError.
    return { classification: 'fatal', effectStatus: 'definitely_not_applied', reason: `programmer_error:${name}` };
  }

  const status = statusCodeOf(err);
  if (status !== undefined) {
    if (status === 408 || status === 429 || status >= 500) {
      return {
        classification: 'transient',
        effectStatus: 'in_doubt',
        reason: status === 429 ? 'http_throttled' : 'http_server_error',
        statusCode: status,
      };
    }
    if (status >= 400) {
      // The provider evaluated and rejected the request: nothing was applied.
      return {
        classification: 'fatal',
        effectStatus: 'definitely_not_applied',
        reason: 'http_client_error',
        statusCode: status,
      };
    }
  }

  const code = (err as { code?: unknown }).code;
  if (typeof code === 'string') {
    if (TRANSIENT_SYSCALL_CODES.has(code)) {
      return { classification: 'transient', effectStatus: 'in_doubt', reason: `network:${code}` };
    }
    if (code.startsWith('08') || TRANSIENT_PG_CODES.has(code)) {
      // Database-side transient. No external effect was in flight.
      return { classification: 'transient', effectStatus: 'definitely_not_applied', reason: `postgres:${code}` };
    }
    if (/^(22|23|42)/.test(code)) {
      // Data exception / constraint violation / syntax error: deterministic, so a retry repeats it.
      return { classification: 'fatal', effectStatus: 'definitely_not_applied', reason: `postgres:${code}` };
    }
  }

  return { classification: 'transient', effectStatus: 'in_doubt', reason: 'unclassified' };
}

// Exponential backoff with full jitter, returned as SECONDS. Never reads a clock: the caller adds
// this duration to the database's NOW(), so available_at is anchored to Postgres time (Section C).
export function backoffSeconds(
  attempts: number,
  policy: { baseSeconds: number; factor: number; maxSeconds: number },
): number {
  const exponent = Math.max(0, attempts - 1);
  const uncapped = policy.baseSeconds * Math.pow(policy.factor, exponent);
  const ceiling = Math.min(uncapped, policy.maxSeconds);
  // Full jitter over [base, ceiling]: spreads a herd of retries that all failed at the same instant.
  const floor = Math.min(policy.baseSeconds, ceiling);
  const jittered = floor + Math.random() * (ceiling - floor);
  return Math.max(1, Math.round(jittered));
}
