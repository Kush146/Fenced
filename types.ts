// types.ts -- shared vocabulary. Lifecycle: pending -> processing -> done | dead_letter, with
// transient failures returning to pending (+backoff) and reaper reclaims bumping epoch. Terminal
// states are never left automatically; replaying a dead-lettered job is an operator action.

export type JobStatus = 'pending' | 'processing' | 'done' | 'dead_letter';

export type LedgerStatus = 'attempting' | 'success' | 'failed';

/** A claimed job. `epoch` is the fencing token: captured once at claim, never refreshed. */
export interface ClaimedJob {
  readonly id: string;
  readonly idempotencyKey: string;
  readonly taskType: string;
  readonly payload: unknown;
  readonly epoch: number;
  readonly attempts: number;
  readonly maxAttempts: number;
  /** Worker identity written to jobs.claimed_by; includes the OS pid. */
  readonly claimedBy: string;
}

// Type alias, not an interface: pg's `query<R extends QueryResultRow>` needs a string index
// signature, which TypeScript only infers implicitly for object-literal type aliases.
/** Raw row shape returned by the claim statement. */
export type ClaimedJobRow = {
  id: string;
  idempotency_key: string;
  task_type: string;
  payload: unknown;
  epoch: number;
  attempts: number;
  max_attempts: number;
};

/** Result of the ledger's "may I fire the side effect?" decision. */
export type LedgerDecision =
  /** No prior record (or a prior definitive failure): the call may fire. */
  | { kind: 'proceed'; priorStatus: LedgerStatus | null }
  /** Someone already completed this side effect. Never call again. */
  | { kind: 'skip'; externalProviderId: string | null }
  /** A recent attempt may have reached the provider: refuse to race it, come back later. */
  | { kind: 'defer'; inDoubtForSeconds: number };

/** What the worker learned from running (or not running) the side effect. */
export interface SideEffectOutcome {
  /** false when the ledger short-circuited the call (already succeeded). */
  readonly performed: boolean;
  readonly externalProviderId: string | null;
}

/** Row returned by the reaper's single-statement reclaim. Type alias, see above. */
export type ReclaimedJob = {
  id: string;
  epoch: number;
};
