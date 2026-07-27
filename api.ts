// api.ts -- the enqueue surface. Layer 1 of the idempotency model.
// Section A as a rule about clients, not HTTP: a client that timed out cannot know whether its first
// request landed, so if the retry errors its only options are retry forever or drop the work. A retry
// must therefore be a success that names the job that already exists.
// The INSERT-then-catch-23505 shape is deliberate: SELECT-then-INSERT is a race where two concurrent
// requests both see "no row" and one takes an unhandled 500. The unique index is the only arbiter that
// cannot be raced, so we let it decide and treat its complaint as information rather than failure.
// Auth: /enqueue and /jobs/:id require X-API-Key or Authorization: Bearer; /healthz stays open for
// probes. Fail-closed -- with no FENCED_API_KEY the process refuses to boot unless
// FENCED_ALLOW_UNAUTHENTICATED=true makes an open API deliberate and auditable.
// Keys compare as SHA-256 digests via timingSafeEqual: `===` leaks the matching prefix length, and raw
// strings in timingSafeEqual throw on length mismatch, which leaks the key length just as well.
// Still missing and still real: per-caller authorization (all keys are equal) and rate limiting.

import { createHash, timingSafeEqual } from 'node:crypto';
import express, {
  type ErrorRequestHandler,
  type NextFunction,
  type Request,
  type RequestHandler,
  type Response,
} from 'express';
import type { DatabaseError } from 'pg';
import { config, describeDatabaseTarget } from './config';
import { apiPool, assertConnectivity, closePool } from './db';
import { GENERIC_TASK_TYPE } from './handler';
import { createLogger, serializeError } from './logger';
import type { JobStatus } from './types';

const log = createLogger('api');
const app = express();

/** Postgres: unique_violation. */
const UNIQUE_VIOLATION = '23505';

const MAX_IDEMPOTENCY_KEY_LENGTH = 255; // jobs.idempotency_key is VARCHAR(255)
const MAX_TASK_TYPE_LENGTH = 50; // jobs.task_type is VARCHAR(50)
const MAX_DELAY_SECONDS = 30 * 24 * 60 * 60;

const INSERT_JOB_SQL = `
  INSERT INTO jobs (idempotency_key, task_type, payload, status, max_attempts, available_at, created_at, updated_at)
  VALUES ($1, $2, $3::jsonb, 'pending', $4, NOW() + ($5::int * INTERVAL '1 second'), NOW(), NOW())
  RETURNING id, status, attempts, max_attempts, created_at
`;

const FIND_BY_KEY_SQL = `
  SELECT id, status, attempts, max_attempts, created_at
  FROM jobs
  WHERE idempotency_key = $1
`;

const FIND_BY_ID_SQL = `
  SELECT id, idempotency_key, task_type, status, epoch, attempts, max_attempts,
         claimed_by, claimed_at, last_heartbeat_at, available_at, created_at, updated_at
  FROM jobs
  WHERE id = $1
`;

type JobRow = {
  id: string;
  status: JobStatus;
  attempts: number;
  max_attempts: number;
  created_at: Date;
};

class BadRequest extends Error {
  override readonly name = 'BadRequest';
  constructor(
    message: string,
    readonly field: string,
  ) {
    super(message);
  }
}

interface EnqueueCommand {
  idempotencyKey: string;
  taskType: string;
  payload: unknown;
  maxAttempts: number;
  delaySeconds: number;
}

function parseEnqueue(body: unknown): EnqueueCommand {
  if (typeof body !== 'object' || body === null || Array.isArray(body)) {
    throw new BadRequest('request body must be a JSON object', 'body');
  }
  const source = body as Record<string, unknown>;

  const key = source.idempotency_key;
  if (typeof key !== 'string' || key.trim().length === 0) {
    throw new BadRequest('idempotency_key is required and must be a non-empty string', 'idempotency_key');
  }
  if (key.length > MAX_IDEMPOTENCY_KEY_LENGTH) {
    throw new BadRequest(`idempotency_key must be at most ${MAX_IDEMPOTENCY_KEY_LENGTH} characters`, 'idempotency_key');
  }

  // One generic type by design, validated so a typo cannot enqueue work no worker will ever claim.
  const taskType = source.task_type ?? GENERIC_TASK_TYPE;
  if (typeof taskType !== 'string' || taskType.length === 0 || taskType.length > MAX_TASK_TYPE_LENGTH) {
    throw new BadRequest(`task_type must be a string of at most ${MAX_TASK_TYPE_LENGTH} characters`, 'task_type');
  }
  if (taskType !== GENERIC_TASK_TYPE) {
    throw new BadRequest(`task_type must be "${GENERIC_TASK_TYPE}"; no other handler is registered`, 'task_type');
  }

  const payload = source.payload ?? {};
  if (typeof payload !== 'object' || payload === null || Array.isArray(payload)) {
    throw new BadRequest('payload must be a JSON object', 'payload');
  }

  const maxAttemptsRaw = source.max_attempts ?? 3;
  if (typeof maxAttemptsRaw !== 'number' || !Number.isInteger(maxAttemptsRaw) || maxAttemptsRaw < 1 || maxAttemptsRaw > 100) {
    throw new BadRequest('max_attempts must be an integer between 1 and 100', 'max_attempts');
  }

  const delayRaw = source.delay_seconds ?? 0;
  if (typeof delayRaw !== 'number' || !Number.isInteger(delayRaw) || delayRaw < 0 || delayRaw > MAX_DELAY_SECONDS) {
    throw new BadRequest(`delay_seconds must be an integer between 0 and ${MAX_DELAY_SECONDS}`, 'delay_seconds');
  }

  return {
    idempotencyKey: key,
    taskType,
    payload,
    maxAttempts: maxAttemptsRaw,
    delaySeconds: delayRaw,
  };
}

function isUniqueViolation(err: unknown): err is DatabaseError {
  return typeof err === 'object' && err !== null && (err as DatabaseError).code === UNIQUE_VIOLATION;
}

function jobResponse(row: JobRow, deduplicated: boolean, idempotencyKey: string): Record<string, unknown> {
  return {
    job_id: row.id,
    idempotency_key: idempotencyKey,
    status: row.status,
    attempts: row.attempts,
    max_attempts: row.max_attempts,
    created_at: row.created_at,
    // Both paths return the same status code (Section A); this flag lives in the body instead, where
    // it cannot break retry logic that only inspects the status code.
    deduplicated,
  };
}

// --- authentication --------------------------------------------------------

function digest(value: string): Buffer {
  return createHash('sha256').update(value, 'utf8').digest();
}

/** Pre-hashed at boot so no request path ever touches the raw configured keys. */
const apiKeyDigests: readonly Buffer[] = config.api.apiKeys.map(digest);

function presentedKey(req: Request): string | null {
  const headerKey = req.get('x-api-key');
  if (typeof headerKey === 'string' && headerKey.length > 0) return headerKey;

  const authorization = req.get('authorization');
  if (typeof authorization === 'string') {
    const bearer = /^Bearer\s+(.+)$/i.exec(authorization.trim());
    const token = bearer?.[1];
    if (token !== undefined && token.length > 0) return token;
  }
  return null;
}

const requireApiKey: RequestHandler = (req, res, next) => {
  // Only reachable when the operator explicitly opted out at startup.
  if (apiKeyDigests.length === 0) {
    next();
    return;
  }

  const presented = presentedKey(req);
  if (presented === null) {
    res.set('WWW-Authenticate', 'Bearer realm="fenced"');
    res.status(401).json({
      error: 'unauthorized',
      message: 'missing credentials: send X-API-Key or Authorization: Bearer <key>',
    });
    return;
  }

  const candidate = digest(presented);
  const accepted = apiKeyDigests.some((known) => timingSafeEqual(known, candidate));
  if (!accepted) {
    // Never log the presented value, not even truncated.
    log.warn('rejected request with an invalid api key', { path: req.path, ip: req.ip ?? null });
    res.status(401).json({ error: 'unauthorized', message: 'invalid credentials' });
    return;
  }

  next();
};

app.use(express.json({ limit: config.api.maxBodyBytes }));
app.disable('x-powered-by');

app.post('/enqueue', requireApiKey, async (req: Request, res: Response, next: NextFunction) => {
  let command: EnqueueCommand;
  try {
    command = parseEnqueue(req.body);
  } catch (err) {
    if (err instanceof BadRequest) {
      res.status(400).json({ error: 'invalid_request', message: err.message, field: err.field });
      return;
    }
    next(err);
    return;
  }

  // Bounded loop: normally one pass. A second only happens if the conflicting row is deleted
  // between our INSERT and our lookup.
  for (let attempt = 1; attempt <= 2; attempt += 1) {
    try {
      const inserted = await apiPool.query<JobRow>(INSERT_JOB_SQL, [
        command.idempotencyKey,
        command.taskType,
        JSON.stringify(command.payload),
        command.maxAttempts,
        command.delaySeconds,
      ]);
      const row = inserted.rows[0];
      if (!row) {
        next(new Error('insert returned no row'));
        return;
      }
      log.info('job enqueued', {
        job_id: row.id,
        idempotency_key: command.idempotencyKey,
        delay_seconds: command.delaySeconds,
      });
      res.status(201).json(jobResponse(row, false, command.idempotencyKey));
      return;
    } catch (err) {
      if (!isUniqueViolation(err)) {
        next(err);
        return;
      }

      // The unique index did its job: this key was seen before, which is a successful retry.
      const existing = await apiPool.query<JobRow>(FIND_BY_KEY_SQL, [command.idempotencyKey]);
      const row = existing.rows[0];
      if (row) {
        log.info('enqueue deduplicated by idempotency_key', {
          job_id: row.id,
          idempotency_key: command.idempotencyKey,
          existing_status: row.status,
          constraint: (err as DatabaseError).constraint ?? null,
        });
        // Same success status code as a fresh insert (Section A).
        res.status(201).json(jobResponse(row, true, command.idempotencyKey));
        return;
      }

      log.warn('unique violation with no surviving row; retrying the insert', {
        idempotency_key: command.idempotencyKey,
        attempt,
      });
    }
  }

  // Two full passes lost the same race: report it honestly instead of guessing.
  res.status(503).json({
    error: 'enqueue_contended',
    message: 'the job for this idempotency_key was created and removed concurrently; retry the request',
  });
});

app.get('/jobs/:id', requireApiKey, async (req: Request, res: Response, next: NextFunction) => {
  // Express 5 types a route param as string | string[]; only a single value is meaningful here.
  const id = typeof req.params.id === 'string' ? req.params.id : '';
  if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(id)) {
    res.status(400).json({ error: 'invalid_request', message: 'id must be a UUID', field: 'id' });
    return;
  }
  try {
    const result = await apiPool.query(FIND_BY_ID_SQL, [id]);
    const row = result.rows[0];
    if (!row) {
      res.status(404).json({ error: 'not_found', message: 'no job with that id' });
      return;
    }
    res.status(200).json(row);
  } catch (err) {
    next(err);
  }
});

app.get('/healthz', async (_req: Request, res: Response) => {
  try {
    await apiPool.query('SELECT 1');
    res.status(200).json({ status: 'ok' });
  } catch (err) {
    log.error('health check failed', { err: serializeError(err) });
    res.status(503).json({ status: 'degraded' });
  }
});

// Terminal error middleware: body-parser failures are the client's problem, everything else is ours
// and its details stay in the log rather than going out over the wire.
const errorHandler: ErrorRequestHandler = (err, _req, res, next) => {
  if (res.headersSent) {
    next(err);
    return;
  }
  const type = (err as { type?: string } | null)?.type;
  if (type === 'entity.parse.failed') {
    res.status(400).json({ error: 'invalid_request', message: 'request body is not valid JSON' });
    return;
  }
  if (type === 'entity.too.large') {
    res.status(413).json({ error: 'payload_too_large', message: `body exceeds ${config.api.maxBodyBytes}` });
    return;
  }
  log.error('unhandled request error', { err: serializeError(err) });
  res.status(500).json({ error: 'internal_error', message: 'the request could not be completed' });
};

app.use(errorHandler);

async function main(): Promise<void> {
  // Fail closed: an API that silently accepts anonymous writes is worse than one that will not boot.
  if (apiKeyDigests.length === 0) {
    if (!config.api.allowUnauthenticated) {
      throw new Error(
        'FENCED_API_KEY is not set. Set it (comma-separated for rotation), ' +
          'or set FENCED_ALLOW_UNAUTHENTICATED=true to run an open API on purpose.',
      );
    }
    log.warn('starting with authentication DISABLED', {
      reason: 'FENCED_ALLOW_UNAUTHENTICATED=true',
      exposure: 'anyone who can reach this port can enqueue work and read job state',
    });
  }

  await assertConnectivity(apiPool);

  const server = app.listen(config.api.port, () => {
    log.info('api listening', {
      port: config.api.port,
      pid: process.pid,
      database: describeDatabaseTarget(),
      pool_max: config.api.poolMax,
      auth: apiKeyDigests.length > 0 ? `x-api-key (${apiKeyDigests.length} key(s) accepted)` : 'DISABLED',
    });
  });

  let shuttingDown = false;
  const shutdown = (signalName: string): void => {
    if (shuttingDown) return;
    shuttingDown = true;
    log.info('shutdown requested', { signal: signalName });

    const force = setTimeout(() => {
      log.warn('grace period elapsed; forcing exit');
      process.exit(1);
    }, config.api.shutdownGraceMs);
    force.unref();

    server.close(async (err) => {
      if (err) log.warn('server did not close cleanly', { err: serializeError(err) });
      clearTimeout(force);
      await closePool(apiPool, 'api');
      log.info('api stopped cleanly');
    });
  };

  for (const signalName of ['SIGINT', 'SIGTERM'] as const) {
    process.on(signalName, () => shutdown(signalName));
  }
}

process.on('unhandledRejection', (reason) => {
  log.error('unhandled promise rejection; api stays up', { err: serializeError(reason) });
});

void main().catch((err) => {
  log.error('api failed to start', { err: serializeError(err) });
  process.exitCode = 1;
});
