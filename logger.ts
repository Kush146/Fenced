// logger.ts -- structured logging. Imports nothing local (not even config) to avoid an import cycle.
// Clock discipline (Section C): the ISO timestamp is display-only and never feeds a scheduling decision.

export type LogLevel = 'debug' | 'info' | 'warn' | 'error';

const LEVEL_WEIGHT: Record<LogLevel, number> = {
  debug: 10,
  info: 20,
  warn: 30,
  error: 40,
};

const LEVEL_COLOR: Record<LogLevel, string> = {
  debug: '\u001b[90m',
  info: '\u001b[36m',
  warn: '\u001b[33m',
  error: '\u001b[31m',
};
const COLOR_RESET = '\u001b[0m';
const COLOR_DIM = '\u001b[2m';

export type LogFields = Record<string, unknown>;

export interface Logger {
  debug(message: string, fields?: LogFields): void;
  info(message: string, fields?: LogFields): void;
  warn(message: string, fields?: LogFields): void;
  error(message: string, fields?: LogFields): void;
  /** Returns a logger that permanently carries the given fields. */
  child(fields: LogFields): Logger;
}

let resolvedLevel: number | null = null;
let resolvedFormat: 'json' | 'pretty' | null = null;

/** Resolved on first use, not at import, so dotenv can populate env from any entrypoint first. */
function minLevel(): number {
  if (resolvedLevel === null) {
    const raw = (process.env.LOG_LEVEL ?? 'info').toLowerCase();
    resolvedLevel = LEVEL_WEIGHT[raw as LogLevel] ?? LEVEL_WEIGHT.info;
  }
  return resolvedLevel;
}

function format(): 'json' | 'pretty' {
  if (resolvedFormat === null) {
    const raw = (process.env.LOG_FORMAT ?? '').toLowerCase();
    if (raw === 'json' || raw === 'pretty') {
      resolvedFormat = raw;
    } else {
      resolvedFormat = process.stdout.isTTY ? 'pretty' : 'json';
    }
  }
  return resolvedFormat;
}

/** Flattens an unknown thrown value into something JSON-safe. */
export function serializeError(err: unknown): LogFields {
  if (err instanceof Error) {
    const out: LogFields = { name: err.name, message: err.message };
    // pg errors and HTTP-ish errors carry useful discriminators.
    for (const key of ['code', 'statusCode', 'status', 'constraint', 'detail', 'severity', 'routine']) {
      const value = (err as unknown as Record<string, unknown>)[key];
      if (value !== undefined) out[key] = value;
    }
    if (err.stack) out.stack = err.stack.split('\n').slice(0, 6).join('\n');
    if (err.cause !== undefined && err.cause !== null) out.cause = serializeError(err.cause);
    return out;
  }
  return { name: 'NonError', message: safeString(err) };
}

function safeString(value: unknown): string {
  if (typeof value === 'string') return value;
  try {
    return JSON.stringify(value) ?? String(value);
  } catch {
    return String(value);
  }
}

/** Monotonic stopwatch. Immune to wall-clock adjustment (Section C). */
export function startTimer(): () => number {
  const startedAt = process.hrtime.bigint();
  return () => Number((process.hrtime.bigint() - startedAt) / 1_000_000n);
}

function emit(level: LogLevel, component: string, bound: LogFields, message: string, fields?: LogFields): void {
  if (LEVEL_WEIGHT[level] < minLevel()) return;

  const merged: LogFields = { ...bound, ...(fields ?? {}) };
  // Display only. Never fed back into scheduling logic -- see file header.
  const timestamp = new Date().toISOString();

  if (format() === 'json') {
    const line = { ts: timestamp, level, component, pid: process.pid, msg: message, ...merged };
    write(level, JSON.stringify(line));
    return;
  }

  const rendered = Object.entries(merged)
    .map(([key, value]) => `${key}=${typeof value === 'object' && value !== null ? safeString(value) : String(value)}`)
    .join(' ');
  const head = `${LEVEL_COLOR[level]}${level.toUpperCase().padEnd(5)}${COLOR_RESET}`;
  const meta = `${COLOR_DIM}${timestamp} ${component}/${process.pid}${COLOR_RESET}`;
  write(level, `${head} ${meta} ${message}${rendered ? ` ${COLOR_DIM}${rendered}${COLOR_RESET}` : ''}`);
}

function write(level: LogLevel, line: string): void {
  // Keep stdout for the event stream, stderr for anything actionable.
  if (level === 'error' || level === 'warn') process.stderr.write(`${line}\n`);
  else process.stdout.write(`${line}\n`);
}

export function createLogger(component: string, bound: LogFields = {}): Logger {
  return {
    debug: (message, fields) => emit('debug', component, bound, message, fields),
    info: (message, fields) => emit('info', component, bound, message, fields),
    warn: (message, fields) => emit('warn', component, bound, message, fields),
    error: (message, fields) => emit('error', component, bound, message, fields),
    child: (fields) => createLogger(component, { ...bound, ...fields }),
  };
}
