// ledger.ts -- layer 2 of the idempotency model: the side-effect ledger.
// `jobs` protects job state; it cannot protect anything outside Postgres. Once a provider is called,
// that call is durable in someone else's database. So this table is the write-ahead record for it:
// commit "about to call" -> call -> commit the outcome. Because the reservation commits first, a
// worker that dies mid-call leaves evidence; recording after the call loses it in the window that matters.
// Schema mismatch, handled deliberately: jobs.idempotency_key is VARCHAR(255) but the ledger's PK is
// UUID, so we derive a stable RFC 4122 v5 UUID from the job key rather than widening a fixed column.

import { createHash } from 'node:crypto';
import type { Pool } from 'pg';
import { config } from './config';
import { withTransaction } from './db';
import type { LedgerDecision, LedgerStatus } from './types';
import type { Logger } from './logger';

// RFC 4122 v5 (namespace + name). SHA-1 is used only as the standard's deterministic name hash --
// it protects nothing and the input is not a secret. Same job key always addresses the same row.
export function deriveLedgerKey(jobIdempotencyKey: string, namespace: string = config.ledger.namespace): string {
  const namespaceBytes = Buffer.from(namespace.replace(/-/g, ''), 'hex');
  if (namespaceBytes.length !== 16) {
    throw new Error(`ledger namespace must be a UUID, received "${namespace}"`);
  }

  const digest = createHash('sha1')
    .update(namespaceBytes)
    .update(Buffer.from(jobIdempotencyKey, 'utf8'))
    .digest();

  const bytes = Buffer.from(digest.subarray(0, 16));
  bytes[6] = ((bytes[6] as number) & 0x0f) | 0x50; // version 5
  bytes[8] = ((bytes[8] as number) & 0x3f) | 0x80; // RFC 4122 variant

  const hex = bytes.toString('hex');
  return [hex.slice(0, 8), hex.slice(8, 12), hex.slice(12, 16), hex.slice(16, 20), hex.slice(20, 32)].join('-');
}

type LedgerRow = {
  status: LedgerStatus;
  external_provider_id: string | null;
  in_doubt_for_seconds: number;
};

// ON CONFLICT DO NOTHING RETURNING yields 0 rows when the row existed: that distinguishes "first
// attempt" from "someone got here first" without a race-prone SELECT-then-INSERT.
const RESERVE_SQL = `
  INSERT INTO idempotency_ledger (idempotency_key, job_id, status, created_at, updated_at)
  VALUES ($1, $2, 'attempting', NOW(), NOW())
  ON CONFLICT (idempotency_key) DO NOTHING
  RETURNING idempotency_key
`;

// FOR UPDATE serialises deciders so two workers cannot both conclude "it's stale, I'll take over".
// The staleness age is computed by the database, never by the worker (Section C).
const INSPECT_SQL = `
  SELECT status,
         external_provider_id,
         GREATEST(0, FLOOR(EXTRACT(EPOCH FROM (NOW() - updated_at))))::int AS in_doubt_for_seconds
  FROM idempotency_ledger
  WHERE idempotency_key = $1
  FOR UPDATE
`;

const TAKEOVER_SQL = `
  UPDATE idempotency_ledger
  SET status = 'attempting',
      job_id = $2,
      updated_at = NOW()
  WHERE idempotency_key = $1
  RETURNING idempotency_key
`;

const FINALIZE_SQL = `
  UPDATE idempotency_ledger
  SET status = $2,
      external_provider_id = COALESCE($3, external_provider_id),
      updated_at = NOW()
  WHERE idempotency_key = $1
  RETURNING status, external_provider_id
`;

// Reserves the right to fire the side effect. Own transaction (Section F), COMMITTED before this
// returns, so the caller physically cannot fire the call inside the reservation transaction.
// Never looks at the job's epoch: the ledger is consulted regardless of epoch state, because fencing
// is a later check on our own row state and cannot close the duplicate-side-effect window.
export async function reserveSideEffect(
  pool: Pool,
  args: { ledgerKey: string; jobId: string; log: Logger },
): Promise<LedgerDecision> {
  const takeoverAfter = config.ledger.takeoverAfterSeconds;

  return withTransaction(pool, async (client): Promise<LedgerDecision> => {
    const inserted = await client.query(RESERVE_SQL, [args.ledgerKey, args.jobId]);
    if (inserted.rowCount === 1) {
      // First attempt for this key. Nobody has ever called the provider.
      return { kind: 'proceed', priorStatus: null };
    }

    const existing = await client.query<LedgerRow>(INSPECT_SQL, [args.ledgerKey]);
    const row = existing.rows[0];
    if (!row) {
      // Vanishingly rare: deleted between INSERT and SELECT. Retry once in-transaction, else throw.
      const reinserted = await client.query(RESERVE_SQL, [args.ledgerKey, args.jobId]);
      if (reinserted.rowCount === 1) return { kind: 'proceed', priorStatus: null };
      throw new Error(`ledger row for ${args.ledgerKey} is neither insertable nor readable`);
    }

    if (row.status === 'success') {
      // The most important branch here: the effect already happened exactly once. Never call again,
      // no matter which worker is asking or how many epochs have passed.
      args.log.warn('side effect already recorded as successful; suppressing duplicate call', {
        ledger_key: args.ledgerKey,
        external_provider_id: row.external_provider_id,
        layer: 'ledger',
      });
      return { kind: 'skip', externalProviderId: row.external_provider_id };
    }

    if (row.status === 'failed') {
      // Definitively rejected before, so nothing was applied and re-firing is safe.
      await client.query(TAKEOVER_SQL, [args.ledgerKey, args.jobId]);
      return { kind: 'proceed', priorStatus: 'failed' };
    }

    // 'attempting': a previous attempt committed intent and never reported back.
    if (row.in_doubt_for_seconds < takeoverAfter) {
      // The original owner could still be alive and mid-call. Refuse to race it.
      return { kind: 'defer', inDoubtForSeconds: row.in_doubt_for_seconds };
    }

    // Past the liveness window, so the previous attempter is presumed dead. Re-firing is safe only
    // because it carries the SAME provider key: a provider that already applied it returns the original.
    args.log.warn('taking over a stale in-doubt ledger slot', {
      ledger_key: args.ledgerKey,
      in_doubt_for_seconds: row.in_doubt_for_seconds,
      takeover_after_seconds: takeoverAfter,
      safety: 'provider-side idempotency key deduplicates the re-fire',
    });
    await client.query(TAKEOVER_SQL, [args.ledgerKey, args.jobId]);
    return { kind: 'proceed', priorStatus: 'attempting' };
  });
}

// Records the outcome. Own transaction, after the call (Section F). `failed` is written only for a
// definitive rejection: an ambiguous failure stays `attempting`, because claiming "no effect
// occurred" when we do not know that licenses a duplicate call on the next attempt.
export async function finalizeSideEffect(
  pool: Pool,
  args: {
    ledgerKey: string;
    status: Extract<LedgerStatus, 'success' | 'failed'>;
    externalProviderId?: string | null;
    log: Logger;
  },
): Promise<void> {
  const result = await withTransaction(pool, (client) =>
    client.query<{ status: LedgerStatus; external_provider_id: string | null }>(FINALIZE_SQL, [
      args.ledgerKey,
      args.status,
      args.externalProviderId ?? null,
    ]),
  );

  if (result.rowCount === 0) {
    // Reserved moments ago, so someone deleted it under us. Loud, but not fatal to the job.
    args.log.error('ledger row disappeared before it could be finalized', {
      ledger_key: args.ledgerKey,
      intended_status: args.status,
    });
    return;
  }

  args.log.info('ledger finalized', {
    ledger_key: args.ledgerKey,
    ledger_status: args.status,
    external_provider_id: result.rows[0]?.external_provider_id ?? null,
  });
}

// Leaves an ambiguous attempt in `attempting` on purpose. A named function so the intent is
// greppable in the logs rather than implied by the absence of a call.
export function leaveSideEffectInDoubt(args: { ledgerKey: string; reason: string; log: Logger }): void {
  args.log.warn('leaving ledger row in doubt: the provider may or may not have applied the request', {
    ledger_key: args.ledgerKey,
    ledger_status: 'attempting',
    reason: args.reason,
    consequence: `no retry may re-fire for ${config.ledger.takeoverAfterSeconds}s, then only under the same provider idempotency key`,
  });
}
