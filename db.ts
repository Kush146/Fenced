// db.ts -- the connection plane (Section B). Two distinct Pool() objects, not two wrappers over one.
// Worker plane is capped at 5, so heavy polling or a wedged handler cannot starve the API's 20 slots.
// `new Pool()` opens no sockets (pg connects lazily), so importing this costs nothing per process.
// The reaper is a separate OS process, so it gets its own instance of workerPool -- hence no 3rd pool.
// application_name attributes load: SELECT application_name, state, count(*) FROM pg_stat_activity ...

import { Pool, type PoolClient, type PoolConfig } from 'pg';
import { config } from './config';
import { createLogger, serializeError } from './logger';

const log = createLogger('db');

function poolConfig(applicationName: string, max: number, statementTimeoutMs: number): PoolConfig {
  return {
    // TLS comes from the connection string (`?sslmode=require`); nothing is silently disabled here.
    connectionString: config.databaseUrl,
    application_name: applicationName,
    max,
    min: 0,
    idleTimeoutMillis: 30_000,
    connectionTimeoutMillis: 5_000,
    keepAlive: true,
    // Server-side guards: one wedged connection eventually wedges the pool, and an abandoned
    // transaction holds row locks that make jobs unclaimable.
    statement_timeout: statementTimeoutMs,
    idle_in_transaction_session_timeout: statementTimeoutMs * 2,
  };
}

/** API plane. Sized for request concurrency. */
export const apiPool = new Pool(poolConfig('fenced-api', config.api.poolMax, config.api.statementTimeoutMs));

/** Worker plane (also used by the reaper process). Hard-capped at 5. */
export const workerPool = new Pool(
  poolConfig('fenced-worker', config.worker.poolMax, config.worker.statementTimeoutMs),
);

// An error on an *idle* pooled client surfaces on the Pool, not on a query. With no listener,
// node-postgres treats it as unhandled and kills the process over a recoverable event.
for (const [name, pool] of [
  ['api', apiPool],
  ['worker', workerPool],
] as const) {
  pool.on('error', (err) => {
    log.error('idle pooled client errored; the pool will replace it', {
      pool: name,
      err: serializeError(err),
    });
  });
}

/** Runs `fn` in BEGIN/COMMIT on one connection: always released, always rolled back on throw. */
export async function withTransaction<T>(pool: Pool, fn: (client: PoolClient) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  let rollbackFailed = false;
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    try {
      await client.query('ROLLBACK');
    } catch (rollbackErr) {
      // Never let a failing ROLLBACK mask the original error.
      rollbackFailed = true;
      log.error('ROLLBACK failed; discarding the connection', { err: serializeError(rollbackErr) });
    }
    throw err;
  } finally {
    // A truthy argument to release() destroys the connection instead of pooling a poisoned one.
    client.release(rollbackFailed ? new Error('connection left in unknown transaction state') : undefined);
  }
}

/** Best-effort connectivity probe used at process start. */
export async function assertConnectivity(pool: Pool): Promise<void> {
  const result = await pool.query<{ now: string; version: string }>(
    'SELECT NOW()::text AS now, current_setting($1) AS version',
    ['server_version'],
  );
  const row = result.rows[0];
  log.info('connected to postgres', {
    server_version: row?.version ?? 'unknown',
    // Sanity check for Section C: this is the clock every decision is made on.
    database_now: row?.now ?? 'unknown',
  });
}

export async function closePool(pool: Pool, name: string): Promise<void> {
  try {
    await pool.end();
    log.info('pool closed', { pool: name });
  } catch (err) {
    log.warn('pool did not close cleanly', { pool: name, err: serializeError(err) });
  }
}
