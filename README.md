# Fenced

A crash-safe distributed task queue on PostgreSQL. Small on purpose: one generic
job type, no DAGs, no multi-step workflows, no dashboard. All of the effort goes
into one property that is genuinely hard to get right:

> **An external side effect happens at most once, even when a worker freezes,
> gets reclaimed, and then wakes up believing it is still in charge.**

Postgres is the only coordination primitive. There is no Redis, no ZooKeeper, no
lease server, and no distributed lock.

`TypeScript` · `Node >= 20.11` · `Express 5` · `pg` (raw SQL, no ORM) ·
`PostgreSQL >= 13`

### There is no hosted demo, on purpose

This repository is not deployed anywhere, and that is a design decision rather
than an unfinished task. The behaviour worth seeing is what happens when a
specific OS process is frozen with `kill -STOP` and resumed minutes later, and no
managed PaaS or serverless platform lets you signal an individual process by pid.
A hosted instance could show an HTTP endpoint returning a UUID while hiding the
fencing token, the reaper, and the zombie detection — the parts the work went
into.

Run it locally instead: [How to verify this works](#how-to-verify-this-works) is a
step-by-step crash test with the expected output at every step. The reasoning for
staying un-deployed, along with the process topology a real deployment would use,
is in [Running this in production](#running-this-in-production).

**Verification status:** the full crash test below has been run end to end against
PostgreSQL 18.4 — worker frozen mid-job, reclaimed by the reaper after the
120-second liveness window, completed by a second worker, then resumed and fenced
out with `Zombie Worker Detected`, leaving exactly one job row, one ledger row and
one provider call.

### Contents

- [What it guarantees, and what it does not](#what-it-guarantees-and-what-it-does-not)
- [Files](#files)
- [1. The fencing token](#1-the-fencing-token)
- [2. Two layers of idempotency](#2-two-layers-of-idempotency)
- [3. Clock discipline](#3-clock-discipline)
- [4. Connection pool isolation](#4-connection-pool-isolation)
- [5. Failure classification](#5-failure-classification)
- [Setup](#setup)
- [How to verify this works](#how-to-verify-this-works) — the crash test
- [API](#api)
- [Running this in production](#running-this-in-production)
- [Known gaps](#known-gaps)

---

## What it guarantees, and what it does not

| Guarantee | Mechanism |
| --- | --- |
| A job is never executed by two workers concurrently *with effect* | `FOR UPDATE SKIP LOCKED` claim + `epoch` fencing token |
| A crashed or frozen worker's job is recovered | Heartbeat + reaper's atomic reclaim |
| A stale worker can never write job state | `WHERE id = $1 AND epoch = $2` on every write |
| An external call is fired at most once per job | `idempotency_ledger` reservation committed *before* the call |
| A client retrying `POST /enqueue` never double-enqueues | `UNIQUE(idempotency_key)` + unique-violation-as-success |
| Timeout decisions survive worker clock drift | Every timestamp comes from `NOW()` |

Not guaranteed, and deliberately so:

- **Exactly-once execution.** Impossible. Execution is at-least-once; *effects*
  are effectively-exactly-once. The queue can always be interrupted between "did
  the thing" and "wrote down that it did the thing", so the ledger is designed to
  make the ambiguity visible and safe rather than to pretend it does not exist.
- **Ordering across jobs.** Claims are FIFO by `created_at`, but retries,
  backoff, and multiple workers all reorder completion.
- **Zero duplicate provider requests without provider cooperation.** In the
  in-doubt case, safety comes from re-sending the *same idempotency key* to the
  provider. If the provider ignores idempotency keys, no client-side design can
  fully close that window.

---

## Files

```
migrations/001_init.sql   fixed schema (+ a note on the two things it does not have)
db.ts                     two isolated Pool() instances; transaction helper
api.ts                    POST /enqueue (idempotency layer 1), GET /jobs/:id, GET /healthz
worker.ts                 claim -> heartbeat -> ledger -> external call -> fenced terminal write
reaper.ts                 single-statement atomic reclaim loop
ledger.ts                 idempotency layer 2: side-effect ledger
handler.ts                the one generic task type + the mock provider
errors.ts                 transient/fatal classification, effect-ambiguity, backoff
config.ts logger.ts types.ts
```

---

## 1. The fencing token

`jobs.epoch` is a plain `INT` that increments on **every transfer of ownership**:

- **+1 when a worker claims the job** (inside the claiming transaction)
- **+1 when the reaper takes it away** from a presumed-dead owner

A worker reads `epoch` once, in its claiming transaction, and never refreshes it.
Every write it makes afterwards carries that captured value:

```sql
UPDATE jobs SET status = 'done', updated_at = NOW()
WHERE id = $1 AND epoch = $2;   -- $2 is the token captured at claim time
```

If the reaper has since reclaimed the job, `epoch` on the row has moved on, the
predicate fails, and the UPDATE **affects 0 rows**. The worker sees
`rowCount === 0`, logs `Zombie Worker Detected`, throws its work product away,
and goes back to polling. It is not killed, it is not signalled, nothing is
revoked from it — it simply stops being able to write.

That is the entire mechanism, and its value is what it does *not* require:

- **No cancellation.** You cannot cancel a SIGSTOP'd process, a paused VM, or a
  worker on the far side of a network partition. Fencing does not try.
- **No trust in the worker's clock.** A worker that thinks its lease is valid for
  another minute because its clock is skewed is still fenced out. Validity is not
  a function of time; it is a function of a number in a row.
- **No distributed lock.** Locks require the holder to notice it lost the lock.
  A token requires nothing of the holder at all — the check happens at the point
  of the write, on the authoritative copy of the data.

Why increment on claim and not only on reclaim? Because a reclaim counter only
distinguishes "reclaimed n times", while a fencing token has to distinguish
*ownership grants*. Bumping on claim means every grant is uniquely numbered, so a
worker that claims a job, gets reclaimed, and then claims the same job again in a
later generation is not confused with its own earlier self.

### Every epoch increment is accounted for

There are exactly two writers of `epoch`, so any value can be decomposed. For the
crash test below, the job ends at `epoch = 3`:

| Event | Writer | `epoch` | `attempts` |
| --- | --- | --- | --- |
| `INSERT` (enqueue) | `api.ts` — column default | `0` | `0` |
| Worker A claims | `worker.ts` — `CLAIM_SQL` | `1` | `1` |
| Reaper reclaims after 120s of silence | `reaper.ts` — `RECLAIM_SQL` | `2` | `1` |
| Worker B claims the reclaimed job | `worker.ts` — `CLAIM_SQL` | `3` | `2` |

`attempts` is the cross-check that makes this unambiguous, because only a claim
increments it: `attempts = 2` proves exactly two claims happened, and
`epoch = 3 = 2 claims + 1 reclaim` leaves no room for a second reclaim (that would
read `epoch = 4`). A second reclaim is also structurally impossible here — the
reaper only matches `status = 'processing'`, and between the reclaim and Worker B's
claim the row was `pending`, after which Worker B heart-beat every 15s.

So a resumed Worker A holding `epoch = 1` is two generations stale, not one. It
does not matter how far behind it is; the only thing the terminal write asks is
whether the token still matches.

### The heartbeat is fenced too

```sql
UPDATE jobs SET last_heartbeat_at = NOW(), updated_at = NOW()
WHERE id = $1 AND epoch = $2 AND claimed_by = $3 AND status = 'processing';
```

Without the epoch predicate, a resumed zombie's heartbeat would keep a row
looking alive and could keep the real owner from ever being protected by the
reaper.

When a heartbeat is fenced out, the worker records it and stops beating — but it
**does not cancel the running handler**. That is intentional, and it is the
subtle part: the handler still has to reach the ledger, because the ledger is
what actually prevents a duplicate side effect. Skipping ahead on the basis of
the epoch would hand the fencing token a job it cannot do.

---

## 2. Two layers of idempotency

They protect different things, they fail in different ways, and neither one can
be built out of the other.

### Layer 1 — API level (`jobs.idempotency_key`, `UNIQUE`)

**Protects against:** a *client* that retried because it did not get an answer.
The work was already enqueued; the response was lost.

`POST /enqueue` attempts the INSERT and catches SQLSTATE `23505`:

```
INSERT -> 23505 -> SELECT id FROM jobs WHERE idempotency_key = $1 -> 201 with that id
```

Two details matter more than they look:

- **The violation is caught, not avoided.** A `SELECT` before the `INSERT` is a
  race: two concurrent requests with the same key both see "no row" and both
  insert, and one gets an unhandled 500. The unique index is the only arbiter
  that cannot be raced, so we let it decide and treat its complaint as
  information.
- **The retry gets the same success status code (201) as the original.** If a
  retry returned `409`, every well-written client would be forced to decide
  between retrying forever and dropping the work. Retries must be boring. The
  response body carries `"deduplicated": true` for clients that want to know,
  where it cannot break status-code-based retry logic.

What layer 1 cannot do: it says nothing about whether the *job ran*, or how many
times its side effect fired. It is a deduplicator for enqueue requests, full
stop.

### Layer 2 — Ledger level (`idempotency_ledger`)

**Protects against:** *our own* at-least-once execution. One job row, one client
request, but three attempts because a worker was reclaimed twice.

Strict ordering, enforced in code (`ledger.ts`, `worker.ts`):

```
1. INSERT ... ON CONFLICT DO NOTHING   status='attempting'   -- own transaction, COMMITTED
2. call the external provider                                -- carries the same idempotency key
3. UPDATE ledger                       status='success'|'failed' (+ external_provider_id)
```

Step 1 commits *before* step 2 begins. That order is the whole point: a worker
that dies mid-call leaves durable evidence that a call may be in flight. Record
the call after it returns and you lose that evidence in exactly the window where
you need it.

The reservation is made **regardless of epoch state**. A zombie worker still
performs step 1 — and step 1 is where it discovers the effect already happened
and suppresses its own call. The fencing check on the terminal write comes much
later and protects a different thing (our row state, not the provider's).

In `handler.ts` this ordering is structural, not a convention: the function that
calls the provider is module-private and only reachable from inside the callback
passed to `performSideEffect()`, which reserves the ledger first. There is no
code path that fires the call without a committed reservation.

Ledger decision table:

| Existing row | Decision | Reasoning |
| --- | --- | --- |
| none | **proceed** | first attempt for this key |
| `success` | **skip** | the effect happened exactly once; never call again |
| `failed` | **proceed** | the provider definitively rejected it, so nothing was applied |
| `attempting`, younger than the doubt window | **defer** | the original owner may be alive and mid-call; do not race it. Released without consuming an attempt |
| `attempting`, older than the doubt window | **proceed** | owner presumed dead; re-fire under the *same* provider key so the provider dedupes |

`failed` is only ever written for a *definitive* rejection (4xx, validation
error). A timeout, a connection reset or a 5xx leaves the row in `attempting` on
purpose: writing `failed` would advertise "no effect occurred", which we do not
know, and would license a duplicate call on the next attempt. This is the
`effectStatus` axis in `errors.ts` — `definitely_not_applied` vs `in_doubt` —
kept separate from the retryable/not-retryable axis, because collapsing the two
is the standard way to turn a network blip into a double charge.

### Why both

| Failure | Layer 1 | Layer 2 |
| --- | --- | --- |
| Client retries a timed-out `POST /enqueue` | catches it | never sees it — no second job row is ever created |
| Worker frozen, reclaimed, resumes and re-runs | irrelevant — one job row all along | catches it |
| Two workers race the same job | irrelevant | catches it (with `SKIP LOCKED` + fencing) |
| Same job retried after a transient provider error | irrelevant | controls whether a re-fire is safe |

Layer 1 dedupes *intent*. Layer 2 dedupes *effect*. A system with only layer 1
double-charges every time the reaper does its job. A system with only layer 2
still creates a pile of duplicate job rows whenever a client retries, each with
its own key, each of which will happily perform its own side effect.

---

## 3. Clock discipline

Every timestamp that participates in a decision is produced by Postgres:

- claim filter — `available_at <= NOW()`
- claim stamps — `claimed_at = NOW()`, `last_heartbeat_at = NOW()`
- heartbeat — `last_heartbeat_at = NOW()`
- reaper predicate — `last_heartbeat_at < NOW() - ($1::int * INTERVAL '1 second')`
- backoff — `available_at = NOW() + ($3::int * INTERVAL '1 second')`
- ledger doubt age — `EXTRACT(EPOCH FROM (NOW() - updated_at))`

Application code only ever produces **durations** (a number of seconds), never
instants. Add a duration to the database's `NOW()` and a worker whose clock is
four minutes fast is still scheduled correctly; let that worker compute
`new Date()` and it hands out a retry time from the future, permanently.

`Date.now()` / `new Date()` appear in exactly one place — the ISO timestamp on a
log line, which is display-only:

```bash
grep -rn "Date.now()\|new Date(" --include="*.ts" . | grep -v node_modules
# logger.ts: the log line timestamp (display only)
```

Elapsed-time measurement uses `process.hrtime.bigint()` (monotonic), so a clock
step never produces a negative duration in the logs.

---

## 4. Connection pool isolation

`db.ts` exports two distinct `Pool()` instances — not two wrappers over one pool:

| Pool | `max` | `application_name` |
| --- | --- | --- |
| `apiPool` | 20 | `fenced-api` |
| `workerPool` | **5** | `fenced-worker` |

A worker that polls hard, or wedges on a slow handler, can exhaust only its own
5 slots. `POST /enqueue` keeps its own budget and stays available, which is the
property that matters during an incident: you can always keep accepting work even
when processing it is broken.

The 5-connection cap is enforced in `config.ts` as a bounds check on
`WORKER_POOL_MAX`, so it cannot be raised from the environment.

The reaper is a separate OS process, so it gets its own instance of `workerPool`
(its own 5-slot budget) just by being a different process. That is why there is no
third pool.

```sql
-- who is holding what
SELECT application_name, state, count(*)
FROM pg_stat_activity WHERE datname = current_database()
GROUP BY 1, 2 ORDER BY 1;
```

---

## 5. Failure classification

| Error | Class | Effect status | Outcome |
| --- | --- | --- | --- |
| 5xx, 408, 429 | transient | in doubt | backoff via `available_at` |
| timeout, `ECONNRESET`, DNS | transient | in doubt | backoff |
| Postgres class 08, `40001`, `40P01`, `57014` | transient | not applied | backoff |
| 4xx (validation, malformed) | **fatal** | not applied | `dead_letter` immediately |
| `TypeError`, `RangeError`, `ReferenceError` | **fatal** | not applied | `dead_letter` immediately |
| unrecognised | transient | in doubt | backoff, bounded by `max_attempts` |

Fatal errors bypass the attempt budget entirely — retrying a validation error or
a `TypeError` on an immutable payload just burns three attempts to reach the same
place, three backoff intervals later.

Backoff is exponential with full jitter (`5s`, `10s`, `20s`, ... capped at
`300s`), computed as a duration and added to `NOW()`.

### The in-doubt floor is not backoff

> Exponential backoff answers a load question, the in-doubt floor answers a
> safety question, and safety wins the `max()`.

When a side effect is left in doubt, the retry delay is floored at the ledger's
doubt window (`120s + 5s` by default) instead of the `5s` the backoff curve would
give. It looks like a backoff tweak; it is a different mechanism with a different
purpose, and conflating the two is worth avoiding:

- **Exponential backoff answers a load question**: "the provider is unhappy, how
  long until it is worth bothering again?" It is tuned for throughput and for not
  hammering a struggling dependency. Retrying early is merely wasteful.
- **The in-doubt floor answers a safety question**: "a previous attempt may have
  already applied this effect, how long until re-firing is *permitted*?"
  Retrying early is not wasteful, it is potentially a duplicate charge.

They also fail in opposite directions. Getting backoff wrong costs latency or
load. Getting the doubt window wrong costs correctness. So the floor is derived
from the ledger's takeover window rather than from the retry curve: the two are
allowed to be configured independently, and the safety constraint always wins the
`max()`. Without the floor, a job whose provider call timed out would wake after
5s, be told `defer` by the ledger, and burn a wake-up cycle every 5s for two
minutes achieving nothing — the mechanism would still be *correct*, just
pointlessly noisy, which is usually how a safety property quietly gets tuned away
later.

Attempts are **refunded** for a deferral or a shutdown-cancellation, because
neither performed any work. Without that, a rolling deploy would quietly
dead-letter perfectly healthy jobs.

---

## Setup

```bash
# 1. Postgres
docker compose up -d          # or point DATABASE_URL at any local instance

# 2. Schema
npm install
npm run migrate               # psql -f migrations/001_init.sql

# 3. Config. Required: FENCED_API_KEY (the API refuses to start without it).
cp .env.example .env
```

Every other value has a default, so `.env` is otherwise optional. For a real key:

```bash
echo "FENCED_API_KEY=$(openssl rand -hex 24)" >> .env
```

Three processes, three terminals:

```bash
npm run api       # :3000
npm run worker    # prints its own pid for the crash test
npm run reaper
```

---

## How to verify this works

This is the definition of done. Run it exactly as written; the timings matter.

### Setup

```bash
docker compose up -d
npm install && npm run migrate
cp .env.example .env

# used by the curl commands below
export FENCED_API_KEY=dev-local-key-change-me
export DATABASE_URL=postgres://fenced:fenced@localhost:5432/fenced
```

**Terminal 1 — API**

```bash
npm run api
```

**Terminal 2 — Worker A**

```bash
npm run worker
```

**Terminal 3 — Worker B**

```bash
npm run worker
```

**Terminal 4 — Reaper**

```bash
npm run reaper
```

Each worker prints its own pid on startup:

```
INFO  worker/41207  crash test: freeze this worker with "kill -STOP 41207", resume with "kill -CONT 41207"
```

### Step 2 — enqueue a job that sleeps 15s before its side effect

**Terminal 5**

```bash
curl -sS -X POST http://localhost:3000/enqueue \
  -H "X-API-Key: $FENCED_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{
    "idempotency_key": "crash-test-001",
    "payload": { "sleep_ms": 15000, "simulate": "success", "target": "acct_demo" }
  }' | jq
```

```json
{
  "job_id": "…",
  "idempotency_key": "crash-test-001",
  "status": "pending",
  "attempts": 0,
  "max_attempts": 3,
  "deduplicated": false
}
```

Save the id: `export JOB=<job_id>`.

### Step 3 — one worker claims it (epoch 0 -> 1), then freeze it

Whichever worker logs `claimed job` owns it. Its terminal shows:

```
INFO  worker/41207  claimed job   job_id=… fencing_token=1 attempt=1
INFO  worker/41207  simulating work before the side effect   sleep_ms=15000
```

Freeze that process **during the 15s sleep** — this is the SIGSTOP window, so do
it promptly:

```bash
kill -STOP 41207      # the pid of the worker that logged "claimed job"
```

If you miss the window the worker simply finishes the job normally (`job
completed`, `epoch` still `1`) and there is nothing to reclaim. That is not a
failure of the system, just of the stopwatch: truncate the tables, raise
`sleep_ms`, and repeat. The freeze has to land *before* the side-effect boundary,
which is exactly where the interesting case lives.

`kill -STOP` is a faithful simulation of the case that breaks naive queues: the
process is not dead, it holds no invalidated handle, it has simply stopped
existing as far as the rest of the system is concerned. It cannot be signalled,
it cannot notice anything, and it will come back.

Confirm the state:

```bash
psql "$DATABASE_URL" -c "SELECT status, epoch, attempts, claimed_by FROM jobs WHERE id = '$JOB';"
```

```
  status    | epoch | attempts |        claimed_by
------------+-------+----------+---------------------------
 processing |     1 |        1 | host#pid41207#a91c0e
```

### Step 4 — wait 2+ minutes: the reaper reclaims (epoch 1 -> 2), Worker B finishes it

The frozen worker runs no timers, so it sends no heartbeats. After 120 seconds of
silence the reaper's next cycle reclaims the job in one statement:

```
WARN  reaper/41240  reclaimed jobs from presumed-dead workers   count=1 stale_after_seconds=120
WARN  reaper/41240  job reclaimed; previous owner is now fenced out   job_id=… new_epoch=2 fenced_epoch=1
```

Worker B claims it (`epoch` 2 -> 3 on its own claim), reserves the ledger, calls
the provider, and completes:

```
INFO  worker/41221  claimed job   fencing_token=3 attempt=2
INFO  worker/41221  ledger reservation committed; external call may fire   prior_ledger_status=null
INFO  worker/41221  calling external provider   provider_idempotency_key=…
INFO  worker/41221  external provider applied the request   external_provider_id=mock_ext_…
INFO  worker/41221  ledger finalized   ledger_status=success
INFO  worker/41221  job completed
```

```bash
psql "$DATABASE_URL" -c "SELECT status, epoch, attempts FROM jobs WHERE id = '$JOB';"
psql "$DATABASE_URL" -c "SELECT status, external_provider_id FROM idempotency_ledger;"
```

```
 status | epoch | attempts        status  |   external_provider_id
--------+-------+----------            ---------+--------------------------
 done   |     3 |        2            success | mock_ext_9f2c…
```

### Step 5 — wake the frozen worker

```bash
kill -CONT 41207
```

Its overdue 15s timer fires immediately. It still believes it holds `epoch = 1`.

### Step 6 — verify it fences itself out and exits cleanly

Worker A's terminal, in order:

```
WARN  worker/41207  heartbeat fenced out: this worker no longer owns the job   held_epoch=1
INFO  worker/41207  simulated work finished; entering the side-effect boundary
WARN  worker/41207  side effect already recorded as successful; suppressing duplicate call   layer=ledger
WARN  worker/41207  side effect suppressed: already performed by an earlier attempt
WARN  worker/41207  Zombie Worker Detected   intent=mark_done held_epoch=1 actual_epoch=3 actual_status=done
WARN  worker/41207  discarding completed work: another epoch owns this job now
INFO  worker/41207  heartbeat ok …        <-- back to normal work on other jobs
```

Both layers are visible in that sequence, doing different jobs:

1. the **ledger** stops the duplicate provider call (layer 2), and
2. the **fencing token** stops the stale `done` write (`held_epoch=1` vs
   `actual_epoch=3`, 0 rows affected).

Then confirm the four things that matter:

```bash
# a) the process is still alive and still working
ps -p 41207

# b) exactly one row in jobs, still done, epoch unchanged by the zombie
psql "$DATABASE_URL" -c "SELECT count(*), max(status), max(epoch) FROM jobs WHERE id = '$JOB';"

# c) exactly ONE ledger row, exactly one provider id
psql "$DATABASE_URL" -c "SELECT count(*) FROM idempotency_ledger;"

# d) no crash: the worker is polling
```

```
 count | max  | max            count
-------+------+-----          -------
     1 | done |   3               1
```

### Step 7 — re-send the identical enqueue request

```bash
curl -sS -o /dev/null -w '%{http_code}\n' -X POST http://localhost:3000/enqueue \
  -H "X-API-Key: $FENCED_API_KEY" \
  -H 'Content-Type: application/json' \
  -d '{
    "idempotency_key": "crash-test-001",
    "payload": { "sleep_ms": 15000, "simulate": "success", "target": "acct_demo" }
  }'
```

```
201
```

Same status code as the original request, and the body carries the **same
`job_id`** with `"deduplicated": true`:

```bash
psql "$DATABASE_URL" -c "SELECT count(*) FROM jobs WHERE idempotency_key = 'crash-test-001';"
```

```
 count
-------
     1
```

One row. The retry did not create a second job, and it did not fail.

### Faster iteration

The 2-minute wait is the specified liveness window. To re-run the loop quickly,
shrink it on the reaper *and* keep the heartbeat proportionate:

```bash
REAPER_STALE_AFTER_SECONDS=15 REAPER_INTERVAL_MS=5000 npm run reaper
WORKER_HEARTBEAT_INTERVAL_MS=3000 LEDGER_TAKEOVER_AFTER_SECONDS=15 npm run worker
```

The steps above assume the defaults (120s / 30s / 15s).

Shrink the heartbeat alongside the window, not just the window. `config.ts` warns
at boot if fewer than four heartbeats can be missed before a reclaim, because a
window that tight starts reclaiming jobs from workers that are merely busy rather
than dead — which is a real failure mode, not a cosmetic one.

If you shorten these for a screen recording or a demo, say so on screen. The
120-second default is the property being demonstrated; a 15-second run shows the
same mechanism on a compressed clock, and pretending otherwise invites the
reasonable suspicion that the wait was never real.

### Other paths worth exercising

```bash
AUTH=(-H "X-API-Key: $FENCED_API_KEY" -H 'Content-Type: application/json')

# fatal error -> dead_letter on attempt 1, ignoring the attempt budget
curl -sS -X POST localhost:3000/enqueue "${AUTH[@]}" \
  -d '{"idempotency_key":"fatal-1","payload":{"simulate":"fatal_error"},"max_attempts":2}'

# a real TypeError inside the handler -> also fatal
curl -sS -X POST localhost:3000/enqueue "${AUTH[@]}" \
  -d '{"idempotency_key":"bug-1","payload":{"simulate":"programmer_error"},"max_attempts":2}'

# transient error -> ledger left in doubt, retry floored to the doubt window
curl -sS -X POST localhost:3000/enqueue "${AUTH[@]}" \
  -d '{"idempotency_key":"flaky-1","payload":{"simulate":"transient_error"},"max_attempts":2}'

# missing / wrong credentials -> 401, and nothing is enqueued
curl -sS -o /dev/null -w '%{http_code}\n' -X POST localhost:3000/enqueue \
  -H 'Content-Type: application/json' -d '{"idempotency_key":"nope","payload":{}}'

# SIGKILL instead of SIGSTOP: the reaper recovers it the same way
kill -9 <worker pid>
```

Expected end state for the three failure jobs:

```
 idempotency_key |   status    | attempts | ledger_status
-----------------+-------------+----------+---------------
 bug-1           | dead_letter |        1 | failed          <- fatal, attempt budget ignored
 fatal-1         | dead_letter |        1 | failed          <- fatal, attempt budget ignored
 flaky-1         | pending     |        1 | attempting      <- in doubt, retry floored to ~125s
```

---

## API

Authentication: `X-API-Key: <key>` or `Authorization: Bearer <key>` on
`/enqueue` and `/jobs/:id`. `/healthz` is open. Missing or invalid credentials
return `401` and enqueue nothing. `FENCED_API_KEY` takes a comma-separated list
so a key can be rotated without a gap; keys are compared as SHA-256 digests with
`timingSafeEqual`. With no key configured the API refuses to start unless
`FENCED_ALLOW_UNAUTHENTICATED=true`.

### `POST /enqueue`

```jsonc
{
  "idempotency_key": "crash-test-001",   // required, <= 255 chars, unique
  "task_type": "generic",                // optional, only "generic" is registered
  "payload": { "sleep_ms": 15000, "simulate": "success", "target": "acct_demo" },
  "max_attempts": 3,                     // optional, 1..100
  "delay_seconds": 0                     // optional, scheduled via NOW() + interval
}
```

`201` on both a fresh insert and a deduplicated retry. `400` on validation
failure. `simulate` accepts `success` | `transient_error` | `fatal_error` |
`programmer_error`.

### `GET /jobs/:id`

The full row, for verification. `GET /healthz` returns `200` / `503`.

---

## Running this in production

This section is reasoning, not configuration. There is no Dockerfile, no
deployment manifest, and no hosted instance, and the last part of this section
explains why that is a deliberate choice rather than an unfinished one.

### Process topology

Three long-lived process types, not one:

| Process | Count | Role |
| --- | --- | --- |
| `api.ts` | N behind a load balancer | accepts enqueue requests, stateless |
| `worker.ts` | N, scaled horizontally | claims and executes jobs |
| `reaper.ts` | 1 or more | reclaims claims that have gone cold |

Workers scale horizontally and nothing coordinates them: `FOR UPDATE SKIP LOCKED`
means a worker either gets a row no one else has or skips past it, so adding
processes adds throughput without adding a coordination problem. The only shared
budget is Postgres connections — each worker process holds at most 5.

**None of these can scale to zero.** A worker that gets scaled down mid-job stops
heart-beating, and two minutes later the reaper reclaims its job and hands it to
someone else. That is correct behaviour, and it is also pointless work: you paid
for the reclaim cycle and the duplicate attempt to achieve what an idle process
would have finished. Scale-to-zero on the API tier is harmless; on the worker tier
it converts normal operation into a recovery path.

**Serverless does not fit the worker or the reaper**, for a structural reason
rather than a preference. A job here holds ownership for as long as the work takes
and proves liveness with a heartbeat every 15 seconds. A Lambda-style execution
model gives you a bounded invocation with no way to keep a background timer alive
across it, so the heartbeat either stops (and the reaper takes the job away from a
worker that is still running) or has to be faked, at which point the liveness
signal stops meaning anything. The API tier is a plain HTTP service and would run
fine as a function; the other two would not.

### Arbitrary restarts are the normal case, not the failure case

Most queue deployments treat a killed worker as an incident. Here it is the
designed-for path, and that changes what you need from a platform.

A worker can be `SIGKILL`ed at any instant. Its job stays `processing` with a
stale heartbeat, the reaper reclaims it in one atomic statement, the epoch
advances, and any write the dead process might somehow still attempt affects zero
rows. Nothing needs to be drained, no lease needs to be released, and no
in-memory state is lost, because the only authoritative state is in Postgres. So
rolling deploys, spot-instance preemption, OOM kills, and node drains are all just
the crash test happening for real.

Two practical consequences:

- **The reaper is safe to run as multiple replicas.** The reclaim is a single
  `UPDATE ... RETURNING` with the staleness predicate evaluated under the row
  lock, so two reapers racing the same cold job produce exactly one reclaim and
  exactly one epoch increment. You do not need leader election, and you do not
  need to guarantee the reaper is a singleton — which matters, because "exactly
  one replica, always" is a promise most schedulers will break during a deploy.
- **Graceful shutdown is an optimisation, not a requirement.** On `SIGTERM` a
  worker stops claiming, gives the in-flight job a drain window
  (`WORKER_SHUTDOWN_DRAIN_MS`, 20s by default) to finish, then cancels it and
  releases it back to `pending` with its attempt refunded — so the job is picked
  up in seconds instead of waiting out the two-minute reaper window. If the
  platform skips straight to `SIGKILL`, the only cost is that latency.

### Platform notes

**Fly.io** is the one managed platform where the crash test itself still runs.
Three process groups in `fly.toml`, Fly Postgres alongside, and `fly ssh console`
gives you a shell inside the machine with real pids — so `kill -STOP` on a
specific worker still works. If a live demo is the goal, this is the only option
that can show the interesting behaviour rather than just the HTTP surface.

**Render / Railway** are the least-effort path to a URL: one web service plus two
background workers from the same repository, with managed Postgres attached.
Neither gives you signal access to an individual process, which means the fencing
token, the reaper's reclaim, and the zombie detection all become invisible — the
deployment can demonstrate `POST /enqueue` returning JSON and nothing more.

**Kubernetes** is the textbook-correct answer: a Deployment for the API behind a
Service, a horizontally scaled Deployment for workers, a small Deployment for the
reaper (replica count genuinely does not matter, per above), Postgres managed
outside the cluster, `FENCED_API_KEY` in a Secret, and `/healthz` wired to a
readiness probe. It is also the wrong amount of effort for a portfolio project,
and saying so is more useful than a half-configured cluster.

### What is missing before any real deploy

Named as gaps, deliberately not fixed:

- **No Dockerfile.** Buildpack platforms would infer one; Fly, Kubernetes, and a
  plain VPS all need an explicit image.
- **The npm scripts are development-only.** `api`, `worker`, and `reaper` all run
  through `tsx`, which is a devDependency, and a production install
  (`npm ci --omit=dev`) drops it. A real deploy needs `npm run build` at image
  build time and entry points against the compiled output — `node dist/api.js`
  and so on — rather than running TypeScript directly.
- **Migrations depend on a local `psql`.** `npm run migrate` shells out to the
  Postgres client, which is not present in a slim Node image. Either install the
  client in the image, run the migration as a one-off job from a machine that has
  it, or move to a migration runner that speaks the wire protocol through `pg`.
- **TLS needs a connection-string change only.** `db.ts` deliberately configures
  no `ssl` option, so TLS is whatever the URL asks for: appending
  `?sslmode=require` to `DATABASE_URL` is sufficient for a managed Postgres, with
  no code change and nothing silently disabling certificate verification.

### Why this is not deployed

The headline behaviour of this project is what happens when a specific OS process
is frozen and later resumed. Demonstrating it requires sending a signal to one
process by pid, and no managed PaaS or serverless platform exposes that.

So a hosted instance would show the least interesting part of the system — an HTTP
endpoint returning a UUID — while hiding the fencing token, the reaper, the
zombie detection, and the two-layer idempotency model, which is where all of the
work went. The terminal walkthrough in *How to verify this works* is a strictly
better artefact than a URL, and it costs nothing to keep running.

---

## Known gaps

Real gaps, listed rather than hidden:

- **Authentication is a single shared API key, and there is no rate limiting.**
  Every valid key has identical rights, so there is no per-caller authorization,
  no audit trail of *who* enqueued what, and nothing stopping one credential from
  filling the queue. A real deployment wants per-caller identity (and therefore
  per-caller quotas) and a limit on `POST /enqueue`.
- **No `last_error` column**, because the schema is fixed. Failure reasons and
  dead-letter causes go to the structured log only. A production version adds
  `last_error` plus a `job_attempts` table for per-attempt history.
- **The mock provider dedupes in-process only.** A real provider dedupes globally
  and durably on the `Idempotency-Key`. Cross-process duplicate suppression here
  comes from the ledger, not from the mock.
- **Ledger rows left `attempting` need reconciliation.** If the provider call
  succeeds but the ledger update fails, the row stays in doubt forever and is
  logged with `needs_reconciliation=true`. Closing that loop requires querying
  the provider by idempotency key — out of scope, but it is the honest end of the
  effectively-exactly-once story.
- **One job in flight per worker process.** Scaling is horizontal (more worker
  processes), which `SKIP LOCKED` makes safe. In-process concurrency would need a
  per-job connection budget under the 5-connection cap.
- **The reaper's predicate has no supporting index**, since the schema is fixed.
  See the note at the bottom of `migrations/001_init.sql`.
- **`jobs` grows without bound.** Terminal rows need an archival job.
