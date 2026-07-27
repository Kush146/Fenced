// config.ts -- the only place env vars are read. Every knob is bounds-checked at boot, so a typo
// fails startup instead of producing a pathological runtime (500-connection pool, heartbeat longer
// than the reaper window, and so on).

import * as dotenv from 'dotenv';
import { createLogger } from './logger';

dotenv.config({ quiet: true });

const log = createLogger('config');

/** Section B: the worker plane may never hold more than this many connections. */
const WORKER_POOL_HARD_CAP = 5;

class ConfigError extends Error {
  override name = 'ConfigError';
}

function str(name: string, fallback: string): string {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === '') return fallback;
  return raw.trim();
}

function int(name: string, fallback: number, min: number, max: number): number {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === '') return fallback;
  const parsed = Number(raw);
  if (!Number.isInteger(parsed)) {
    throw new ConfigError(`${name} must be an integer, received "${raw}"`);
  }
  if (parsed < min || parsed > max) {
    throw new ConfigError(`${name} must be between ${min} and ${max}, received ${parsed}`);
  }
  return parsed;
}

function bool(name: string, fallback: boolean): boolean {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === '') return fallback;
  const normalized = raw.trim().toLowerCase();
  if (['1', 'true', 'yes', 'on'].includes(normalized)) return true;
  if (['0', 'false', 'no', 'off'].includes(normalized)) return false;
  throw new ConfigError(`${name} must be a boolean, received "${raw}"`);
}

/** Minimum length for a credential that guards a write endpoint. */
const MIN_API_KEY_LENGTH = 16;

// Comma-separated so a key can be rotated with no gap. Short keys are rejected at boot: a
// 4-character API key is worse than none, because it looks like protection.
function secretList(name: string): readonly string[] {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === '') return [];
  const keys = raw
    .split(',')
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0);

  for (const [index, key] of keys.entries()) {
    if (key.length < MIN_API_KEY_LENGTH) {
      // The value itself is never echoed, only its position and length.
      throw new ConfigError(
        `${name}[${index}] is ${key.length} characters; at least ${MIN_API_KEY_LENGTH} are required`,
      );
    }
  }
  return keys;
}

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

function uuid(name: string, fallback: string): string {
  const value = str(name, fallback);
  if (!UUID_RE.test(value)) {
    throw new ConfigError(`${name} must be a UUID, received "${value}"`);
  }
  return value.toLowerCase();
}

export const config = {
  databaseUrl: str('DATABASE_URL', 'postgres://fenced:fenced@localhost:5432/fenced'),

  api: {
    port: int('PORT', 3000, 1, 65_535),
    poolMax: int('API_POOL_MAX', 20, 1, 200),
    statementTimeoutMs: int('API_STATEMENT_TIMEOUT_MS', 5_000, 100, 60_000),
    /** Payloads are job arguments, not file uploads. */
    maxBodyBytes: str('API_MAX_BODY', '256kb'),
    shutdownGraceMs: int('API_SHUTDOWN_GRACE_MS', 10_000, 0, 120_000),
    /** Accepted API keys. Empty means unauthenticated, which api.ts refuses by default. */
    apiKeys: secretList('FENCED_API_KEY'),
    /** Explicit, auditable opt-out from authentication. */
    allowUnauthenticated: bool('FENCED_ALLOW_UNAUTHENTICATED', false),
  },

  worker: {
    /** Hard-capped at 5 (Section B); the cap lives in the bounds check so env cannot raise it. */
    poolMax: int('WORKER_POOL_MAX', WORKER_POOL_HARD_CAP, 1, WORKER_POOL_HARD_CAP),
    statementTimeoutMs: int('WORKER_STATEMENT_TIMEOUT_MS', 15_000, 100, 120_000),
    pollIntervalMs: int('WORKER_POLL_INTERVAL_MS', 1_000, 50, 60_000),
    /** Spreads the poll of N idle workers so they do not collide every tick. */
    pollJitterMs: int('WORKER_POLL_JITTER_MS', 250, 0, 10_000),
    /** Section D: heartbeat every 15 seconds. */
    heartbeatIntervalMs: int('WORKER_HEARTBEAT_INTERVAL_MS', 15_000, 1_000, 120_000),
    /** How long SIGTERM waits for the in-flight job before giving up on it. */
    shutdownDrainMs: int('WORKER_SHUTDOWN_DRAIN_MS', 20_000, 0, 120_000),
  },

  reaper: {
    /** Section E: every 30-60 seconds. */
    intervalMs: int('REAPER_INTERVAL_MS', 30_000, 1_000, 60_000),
    /** Section E: no heartbeat for 2 minutes means the owner is presumed dead. */
    staleAfterSeconds: int('REAPER_STALE_AFTER_SECONDS', 120, 5, 3_600),
  },

  ledger: {
    /** Namespace for deriving the ledger's UUID key from the job's VARCHAR key. */
    namespace: uuid('LEDGER_KEY_NAMESPACE', '2f9c1b7e-5c6a-4d3b-9a1f-0e8d7c6b5a44'),
    /** How long `attempting` stays in doubt. Keep >= the reaper window or a live owner loses its slot. */
    takeoverAfterSeconds: int('LEDGER_TAKEOVER_AFTER_SECONDS', 120, 5, 3_600),
  },

  backoff: {
    baseSeconds: int('BACKOFF_BASE_SECONDS', 5, 1, 3_600),
    factor: int('BACKOFF_FACTOR', 2, 1, 10),
    maxSeconds: int('BACKOFF_MAX_SECONDS', 300, 1, 86_400),
  },
} as const;

// --- cross-field invariants ------------------------------------------------

// A worker must survive several missed heartbeats, or one slow GC pause causes duplicate execution.
const beatsBeforeReclaim = (config.reaper.staleAfterSeconds * 1_000) / config.worker.heartbeatIntervalMs;
if (beatsBeforeReclaim < 4) {
  log.warn('reaper window is tight relative to the heartbeat interval', {
    heartbeat_interval_ms: config.worker.heartbeatIntervalMs,
    reaper_stale_after_seconds: config.reaper.staleAfterSeconds,
    missed_beats_before_reclaim: Number(beatsBeforeReclaim.toFixed(2)),
    advice: 'aim for >= 4 missed heartbeats before a reclaim',
  });
}

if (config.ledger.takeoverAfterSeconds < config.reaper.staleAfterSeconds) {
  log.warn('ledger takeover window is shorter than the reaper window', {
    ledger_takeover_after_seconds: config.ledger.takeoverAfterSeconds,
    reaper_stale_after_seconds: config.reaper.staleAfterSeconds,
    risk: 'an in-doubt ledger slot could be taken over while its owner is still live',
  });
}

/** Redacts credentials so a connection target can be logged safely. */
export function describeDatabaseTarget(): string {
  try {
    const parsed = new URL(config.databaseUrl);
    const database = parsed.pathname.replace(/^\//, '') || '(default)';
    return `${parsed.hostname}:${parsed.port || '5432'}/${database}`;
  } catch {
    return '(unparsable DATABASE_URL)';
  }
}
