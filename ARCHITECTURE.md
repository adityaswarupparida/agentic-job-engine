# Resumable Agentic Simulation Pipeline — Architecture

## Problem

Scientific simulation jobs are long-running, expensive, and frequently interrupted. The system must let users submit, monitor, pause, resume, and cancel jobs — with correctness guarantees when workers die mid-job, when the system is overloaded, and when high-priority work arrives during contention.

## Core principle

> **A job's state must survive the death of whatever is running it.**

Every component below is organized around this property. Solving it cleanly at Level 1 means pause/resume, governed preemption, and DAG re-execution after partial failure all fall out of the same machinery.

---

## Component overview

```
                        ┌────────────────────┐
                        │   Client / User    │
                        └──────────┬─────────┘
                                   │  HTTP
                        ┌──────────▼─────────┐
                        │      API Layer     │
                        │ submit/status/     │
                        │ pause/resume/cancel│
                        └──────────┬─────────┘
                                   │
                        ┌──────────▼─────────┐
                        │     pgbouncer      │
                        └──────────┬─────────┘
                                   │
                        ┌──────────▼─────────┐
                        │     Postgres       │  ◄── single source of truth
                        │  jobs, leases,     │      (state + queue + dependencies)
                        │  checkpoint refs   │
                        └─────┬──────────┬───┘
                              │          │
              ┌───────────────┘          └───────────────┐
              │                                          │
   ┌──────────▼─────────┐                    ┌──────────▼─────────┐
   │   Worker Pool      │                    │   Reaper (periodic) │
   │   (N workers,      │                    │   reclaims jobs with│
   │    configurable)   │                    │   expired leases    │
   │                    │                    └─────────────────────┘
   │  - poll & lease    │
   │  - heartbeat       │
   │  - run sim         │
   │  - checkpoint      │            ┌────────────────────────┐
   │  - honor signals   │───────────▶│   Object storage (S3)   │
   │                    │            │   checkpoint blobs +    │
   └────────────────────┘            │   job artifacts         │
                                     └─────────────────────────┘
```

### Components

| Component | Responsibility |
|---|---|
| **API Layer** | HTTP endpoints; admission control; signal writes (pause/cancel) |
| **Postgres** | System of record for jobs, leases, queue order, checkpoint pointers, dependencies. Queue semantics via `SELECT … FOR UPDATE SKIP LOCKED` |
| **pgbouncer** | Connection pooling; mandatory at any non-trivial worker count |
| **Object storage** | Durable storage for checkpoint blobs and inter-job artifacts. Postgres holds only the pointer + hash |
| **Worker pool** | Configurable N processes/containers. Each runs a polling loop: lease → heartbeat → execute → checkpoint → ack |
| **Scheduler** | Logic embedded in the worker dispatch query: priority order, floor invariant, aging, preemption decisions |
| **Reaper** | Periodic process (or sidecar on any worker) that reclaims jobs whose lease has expired |

---

## Why these choices

| Decision | Choice | Why not the alternative |
|---|---|---|
| Queue substrate | **Postgres** | Kafka is the wrong shape (immutable log, per-offset ack, no visibility timeout, no mutating job state). Redis Streams is faster but introduces two-system consistency cost we don't need at sim-workload throughput |
| Recovery model | **Cooperative checkpointing** | Container snapshots (CRIU) require nothing from sim code but are fragile. Kill-and-restart wastes hours of compute and makes Level 2 preemption catastrophically expensive |
| Liveness | **Lease + heartbeat** (write-based) | A central health-checker is N×N. Lease expiry is N writes + 1 reaper scan |
| Blob location | **Object storage, not Postgres** | DB rate is fine for tiny heartbeat updates; payload size is what would kill it. Pointer rows stay small |

---

## Data model

The schema is split into six tables, separated by **write frequency** and **purpose**. The hot write path (heartbeats) hits a tiny narrow table; the wide `jobs` row is updated rarely. History tables (attempts, checkpoints, signals) are append-only.

```sql
-- ============================================================================
-- 1. jobs — core table. Definition + lifecycle state. Written rarely.
-- ============================================================================
CREATE TABLE jobs (
    id                UUID PRIMARY KEY,
    user_id           TEXT NOT NULL,                 -- from auth context
    idempotency_key   TEXT,                          -- nullable; client-supplied

    payload           JSONB NOT NULL,

    priority_class    TEXT NOT NULL
                        CHECK (priority_class IN ('high','mid','low')),
    preempt_eligible  BOOLEAN NOT NULL DEFAULT FALSE,
    deadline          TIMESTAMPTZ,                   -- nullable; SLA hint

    status            TEXT NOT NULL
                        CHECK (status IN
                          ('queued','running','paused','succeeded',
                           'failed','cancelled','dead_letter')),
    scheduled_after   TIMESTAMPTZ NOT NULL DEFAULT now(),

    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at       TIMESTAMPTZ,

    UNIQUE (user_id, idempotency_key)                -- per-user scope; multiple NULLs allowed
);

-- Dispatch: ready jobs in (class, age) order, respecting backoff
CREATE INDEX jobs_dispatch_idx
  ON jobs (scheduled_after, priority_class, created_at)
  WHERE status = 'queued';


-- ============================================================================
-- 2. job_leases — hot liveness state. One row per running job. Tiny + churny.
-- ============================================================================
CREATE TABLE job_leases (
    job_id           UUID PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    worker_id        TEXT NOT NULL,
    lease_expires_at TIMESTAMPTZ NOT NULL,
    heartbeat_at     TIMESTAMPTZ NOT NULL
);

-- Reaper scans only this small table for expired leases
CREATE INDEX job_leases_expiry_idx ON job_leases (lease_expires_at);


-- ============================================================================
-- 3. job_checkpoints — append-only. Latest = ORDER BY step DESC LIMIT 1.
-- ============================================================================
CREATE TABLE job_checkpoints (
    job_id      UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    step        BIGINT NOT NULL,                     -- monotonic per job
    blob_ref    TEXT NOT NULL,                       -- s3://... pointer
    sha256      TEXT NOT NULL,                       -- integrity check on resume
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, step)
);


-- ============================================================================
-- 4. job_attempts — append-only execution log. One row per dispatch.
-- ============================================================================
CREATE TABLE job_attempts (
    id           BIGSERIAL PRIMARY KEY,
    job_id       UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    attempt_num  INT NOT NULL,                       -- 1, 2, 3, ...
    worker_id    TEXT NOT NULL,
    started_at   TIMESTAMPTZ NOT NULL,
    ended_at     TIMESTAMPTZ,                        -- null while running
    outcome      TEXT
                  CHECK (outcome IN
                    ('succeeded','failed','lease_expired',
                     'preempted','cancelled')),
    error        TEXT,                               -- error message if outcome='failed'
    UNIQUE (job_id, attempt_num)
);

CREATE INDEX job_attempts_job_idx ON job_attempts (job_id);


-- ============================================================================
-- 5. job_signals — control signals queue. Worker drains at checkpoint boundary.
-- ============================================================================
CREATE TABLE job_signals (
    id            BIGSERIAL PRIMARY KEY,
    job_id        UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    signal        TEXT NOT NULL
                    CHECK (signal IN ('pause','cancel','resume')),
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    consumed_at   TIMESTAMPTZ
);

-- Cheap "any unconsumed signals for this job?" lookup
CREATE INDEX job_signals_pending_idx
  ON job_signals (job_id)
  WHERE consumed_at IS NULL;


-- ============================================================================
-- 6. job_dependencies — DAG edges. Empty for flat jobs (Levels 1 & 2).
-- ============================================================================
CREATE TABLE job_dependencies (
    parent_id UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,  -- must succeed first
    child_id  UUID NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,  -- waits on parent
    PRIMARY KEY (parent_id, child_id)
);

CREATE INDEX job_deps_child_idx  ON job_dependencies (child_id);
CREATE INDEX job_deps_parent_idx ON job_dependencies (parent_id);
```

### Relationships

```
                          ┌──────────────┐
                          │    jobs      │  ◄──── source of truth, written rarely
                          └──────┬───────┘
                                 │ 1
              ┌──────────────────┼──────────────────┬───────────────────┐
              │ 0..1             │ 0..N             │ 0..N              │ 0..N
       ┌──────▼──────┐    ┌──────▼──────┐    ┌──────▼──────┐    ┌──────▼──────────┐
       │ job_leases  │    │job_attempts │    │job_signals  │    │job_checkpoints  │
       │ (hot)       │    │ (history)   │    │ (queue)     │    │ (history)       │
       └─────────────┘    └─────────────┘    └─────────────┘    └─────────────────┘

       ┌──────────────────────────┐
       │   job_dependencies       │  self-referential edges on jobs
       │   (parent_id, child_id)  │
       └──────────────────────────┘
```

### Per-table summary

| Table | Purpose | Write pattern |
|---|---|---|
| `jobs` | Definition + lifecycle state | Rare — only on transitions |
| `job_leases` | Who owns this job right now and until when | Hot — every ~10s while running |
| `job_checkpoints` | Append-only history of resume points | Every ~5 min while running |
| `job_attempts` | Append-only log of every dispatch | Twice per attempt (start + end) |
| `job_signals` | Queue of pause/cancel/resume requests | Rare — only when user signals |
| `job_dependencies` | DAG edges between jobs (Level 3) | Once at submit |

### Notes on the schema

- **Hot/cold separation.** `job_leases` is the only table written every heartbeat interval. The wide `jobs` row is only touched on lifecycle transitions (dispatch, complete, signal, etc.). Heartbeats no longer churn the fat table or dirty its indexes.
- **`status='queued'`** is the partial-index condition on `jobs_dispatch_idx` so the dispatch index stays small as completed jobs accumulate.
- **Append-only history tables (`job_attempts`, `job_checkpoints`, `job_signals`)** have no UPDATEs (except `consumed_at` on signals). New events = INSERT. Easy to reason about, easy to audit.
- **Cascading deletes everywhere.** Deleting a `jobs` row cleans up its leases, attempts, checkpoints, signals, and edges — important for the eventual archive job.
- **`UNIQUE (user_id, idempotency_key)`** scopes idempotency keys per user, preventing one user's keys from leaking access to another user's jobs. Multiple NULLs allowed (Postgres default), so clients that don't supply a key still get fresh inserts.
- **`UNIQUE (job_id, attempt_num)`** prevents accidentally creating two attempt records with the same number for the same job — a guard against worker bugs.
- **Counters are derived, not denormalized.** `attempt_count = SELECT count(*) FROM job_attempts WHERE job_id=$1`, `preempt_count = SELECT count(*) FROM job_attempts WHERE job_id=$1 AND outcome='preempted'`. Dispatch never asks "how many attempts?" — see "Worker loop" below.
- **Never `DELETE`** completed `jobs` rows during normal operation — terminal states stay for audit. Periodic archival job moves rows older than retention window to a cold table.

### Deferred from this schema (deliberately)

- **`kind` column on `jobs`** — added when there's more than one handler type.
- **Auth/tenancy detail beyond `user_id`** — `user_id` is a placeholder for whatever the auth layer resolves to.
- **Job-kind config table** — once `kind` exists, you'll likely want a `job_kinds` table for per-kind defaults (max_attempts, default checkpoint cadence, payload schema).
- **Resource hints** (estimated runtime/memory) — not needed for correctness; useful for smarter scheduling later.
- **Tags/labels** — for filtering and observability slicing. Add when ops needs it.

---

## State machine

```
                  submit
                    │
                    ▼
         ┌──────────────────┐
         │     queued       │◄───────────────┐
         └────────┬─────────┘                │
                  │ worker leases            │ retry / resume
                  ▼                          │
         ┌──────────────────┐                │
         │     running      │────────────────┤
         └──┬────┬────┬─────┘                │
            │    │    │                      │
   succeeds │    │    │ pause signal /       │
            │    │    │ preemption           │
            │    │    ▼                      │
            │    │  ┌──────────┐             │
            │    │  │  paused  │─────────────┤
            │    │  └──────────┘             │
            │    │                           │
            │    │ fails (transient)         │
            │    │  & attempt < max          │
            │    └──────────────────────────►┘
            │
            │       ┌──────────────┐
            ├──────►│  succeeded   │   (terminal)
            │       └──────────────┘
            │       ┌──────────────┐
            ├──────►│   failed     │   (terminal — non-retryable, or attempts exhausted)
            │       └──────────────┘
            │       ┌──────────────┐
            ├──────►│  cancelled   │   (terminal — user-initiated)
            │       └──────────────┘
                    ┌──────────────┐
                    │ dead_letter  │   (terminal — repeated deterministic failure)
                    └──────────────┘
```

---

## Worker loop (single iteration)

```
1. Dispatch (atomic, in one transaction):

   -- Pick the next ready job
   SELECT id FROM jobs
    WHERE status = 'queued'
      AND scheduled_after <= now()
      AND NOT EXISTS (                            -- DAG dep check (no-op for flat jobs)
        SELECT 1 FROM job_dependencies d
         JOIN jobs p ON p.id = d.parent_id
         WHERE d.child_id = jobs.id AND p.status <> 'succeeded'
      )
    ORDER BY priority_class_rank, created_at         -- + aging boost in computation
    LIMIT 1
    FOR UPDATE SKIP LOCKED;

   -- Mark it running
   UPDATE jobs SET status = 'running' WHERE id = $picked;

   -- Take the lease (insert into hot table)
   INSERT INTO job_leases (job_id, worker_id, lease_expires_at, heartbeat_at)
   VALUES ($picked, $me, now() + lease_duration, now());

   -- Open an attempt row
   INSERT INTO job_attempts (job_id, attempt_num, worker_id, started_at)
   VALUES ($picked,
           (SELECT COALESCE(max(attempt_num), 0) + 1
              FROM job_attempts WHERE job_id = $picked),
           $me, now())
   RETURNING id INTO $attempt_id;

2. Load latest checkpoint if any:
   SELECT blob_ref, sha256, step
     FROM job_checkpoints
    WHERE job_id = $picked
    ORDER BY step DESC LIMIT 1;

3. Run simulation step loop:
   - every heartbeat_interval:
       UPDATE job_leases
          SET heartbeat_at = now(),
              lease_expires_at = now() + lease_duration
        WHERE job_id = $picked AND worker_id = $me;     -- fencing check
   - every checkpoint_interval (or every N steps):
       * write blob to S3
       * INSERT INTO job_checkpoints (job_id, step, blob_ref, sha256, ...)
   - every iteration: check pending signals
       SELECT signal FROM job_signals
        WHERE job_id = $picked AND consumed_at IS NULL
        ORDER BY created_at DESC LIMIT 1;
       * 'pause'  → checkpoint, set status='paused', mark signal consumed,
                    close attempt with outcome='cancelled', DELETE lease, exit
       * 'cancel' → cleanup, set status='cancelled', mark signal consumed,
                    close attempt with outcome='cancelled', DELETE lease, exit

4. On clean completion (one transaction):
   UPDATE jobs SET status='succeeded', finished_at=now() WHERE id = $picked;
   UPDATE job_attempts SET ended_at=now(), outcome='succeeded' WHERE id = $attempt_id;
   DELETE FROM job_leases WHERE job_id = $picked;

5. On exception (one transaction):
   - Close the attempt:
       UPDATE job_attempts
          SET ended_at=now(), outcome='failed', error=$err
        WHERE id = $attempt_id;
   - Decide retry vs terminal based on attempt count:
       n := SELECT count(*) FROM job_attempts WHERE job_id=$picked;
       if transient AND n < max_attempts:
           UPDATE jobs
              SET status='queued',
                  scheduled_after = now() + backoff(n)
            WHERE id = $picked;
       else:
           UPDATE jobs SET status='dead_letter' WHERE id = $picked;
   - DELETE FROM job_leases WHERE job_id = $picked;
```

**Why retry decisions live at attempt-completion, not at dispatch.** The dispatch query never has to ask "how many attempts has this job had?" — it only checks `status='queued' AND scheduled_after <= now()`. The "have we exhausted retries?" decision is made by the worker that just failed, when it closes its own attempt row. This keeps the hot-path query simple and removes the need for a denormalized `attempt_count` column on `jobs`.

---

## Reaper loop

```
Every reaper_interval (e.g., 30s), in one transaction:

  -- Find expired leases (small table — only currently-running jobs)
  WITH expired AS (
    DELETE FROM job_leases
     WHERE lease_expires_at < now()
     RETURNING job_id, worker_id
  )
  -- Mark the orphaned jobs as queued (they keep their checkpoint history)
  UPDATE jobs
     SET status = 'queued'
   WHERE id IN (SELECT job_id FROM expired);

  -- Close the abandoned attempts
  UPDATE job_attempts
     SET ended_at = now(),
         outcome  = 'lease_expired'
   WHERE outcome IS NULL
     AND job_id IN (SELECT job_id FROM expired);
```

The job retains its checkpoint history (rows in `job_checkpoints` are not deleted), so when redispatched it resumes from the latest one. Worker death = at most `(time_since_last_checkpoint + reaper_interval)` of lost work.

---

## Level 2 — reliability layer

### Backpressure

API rejects (HTTP 503) when `count(status='queued') > admission_high_watermark`. Resumes accepting at `low_watermark`. Bounded intake is a hard requirement; unbounded queues are how systems die under sustained load.

### Retries

- Attempt count is **derived** from `job_attempts` (one row per dispatch), not stored on `jobs`.
- The retry decision is made by the **worker that just failed**, when it closes its attempt row — not by the dispatch query. This keeps dispatch hot-path simple.
- On exception, classify:
  - **Transient** (worker died, network blip, OOM): re-queue with exponential backoff + jitter. `scheduled_after = now() + base * 2^n + jitter`, where `n = count(*) FROM job_attempts`.
  - **Deterministic** (sim crashed on same input twice in a row at the same step): mark `dead_letter` immediately. No point retrying.
- Cap total attempts (e.g., 5). Beyond that → `dead_letter`.

### Priority and starvation prevention — the real design

The starvation property is **carried by capacity floors, not by the priority field.** Three layered mechanisms:

#### 1. Reserved capacity floors (the primary guarantee)

Per-class minimums, configured at deployment:

```yaml
worker_pool_size: 100
floors:
  high: 60
  mid:  30
  low:  10
```

Sum of floors ≤ pool size. Slack capacity (`pool_size - sum(floors)`) is shared opportunistically.

**Invariant:** at any time, the scheduler may not perform an action (dispatch, downgrade, preemption) that would cause `running_count[class] < floor[class]` for any class.

This *alone* prevents class-level starvation. Even infinite high-pri arrivals cannot reduce low-pri's running capacity below 10.

#### 2. Opportunistic downgrade (capacity utilization)

When a class's queue is empty, workers nominally serving that class may pick up work from lower-priority queues so capacity isn't wasted. Once they pick up a job they commit to running it (subject to preemption, see below).

#### 3. Aging within a class (intra-class fairness)

`effective_priority = base_priority + (now - submitted_at) * age_factor`

Bounds individual wait time inside a queue. Older jobs eventually outrank newer jobs of the same class.

### Preemption — what it is and is not

Preemption exists to **restore a violated floor**, not to grant special powers to specific jobs.

A floor gets violated when downgrade has lent capacity from class X to class Y, then class X demand returns. The scheduler restores the floor by pausing one of the borrowed jobs.

**Preemption rules (all must hold):**

1. **Floor check (hard):** preemption is only legal if it does *not* push any class below its floor. Pausing the candidate must result in `running_count[victim_class] >= floor[victim_class]`.
2. **Strictly lower priority:** never preempt a job in the same class as the preemptor.
3. **Per-job preempt count cap:** a job may be preempted at most `max_preempts_per_job` times (e.g., 3). After that it is marked untouchable for the remainder of the run.
4. **Min runtime:** candidate must have been running ≥ `min_runtime_before_preempt` (e.g., 5 min). Don't pause jobs that just started.
5. **Bounded lost work:** candidate's `time_since_last_checkpoint` must be ≤ `max_acceptable_lost_work` (e.g., 10 min). If exceeded, choose a different candidate.
6. **System-wide preemption budget:** rate-limit preemptions per minute. Stops misclassification or floods from cascading.

`preempt_eligible` flag on a job means: **"if downgrade has caused my class to over-allocate and a floor needs restoring, I am willing to be a victim candidate."** It's an opt-in to *being paused*, not permission to *do* the pausing.

### Worker classes vs. fungible workers

Workers themselves are **not** pinned to a class. The "floor" is a scheduler invariant, enforced at dispatch time, not a physical pool partition. This is simpler to operate and avoids the wasted-capacity failure mode of strict pools.

---

## Configuration surface

```yaml
# Capacity
worker_pool_size: 100
floors: { high: 60, mid: 30, low: 10 }

# Liveness
heartbeat_interval: 10s
lease_duration:     30s        # > 2 * heartbeat_interval, room for one missed beat
reaper_interval:    30s

# Checkpointing (sim-side, declared per job type)
checkpoint_every: 5min         # OR every N simulation steps
max_acceptable_lost_work: 10min

# Scheduling
age_factor: 0.01               # priority units per second of wait
admission_high_watermark: 10000
admission_low_watermark:  8000

# Retries
max_attempts: 5
backoff_base: 2s
backoff_jitter: 0.3            # ±30%

# Preemption governors
max_preempts_per_job: 3
min_runtime_before_preempt: 5min
preemption_rate_limit: 10/min
```

---

## Key invariants (the contract)

| Invariant | Why it matters | Enforced by |
|---|---|---|
| **Lease + heartbeat liveness** | Worker death cannot orphan a job | Reaper |
| **Checkpoint contract** | Sim must periodically write durable state | Sim implementation; framework provides API |
| **Idempotent retry** | At-least-once execution of a step is safe given checkpoint | Sim implementation; resume-from-checkpoint guarantees this |
| **Floor invariant** | No class can be starved | Scheduler: every dispatch / preemption decision checks `running_count >= floor` |
| **Bounded preemption per job** | No individual job is paused indefinitely | `preempt_count` cap |
| **Aging** | No individual job waits indefinitely within its class | `effective_priority` computation |
| **Bounded admission** | System cannot be DOS'd by submission flood | API admission watermarks |

The user-facing guarantee these combine into:

> Every accepted job will eventually run to completion in finite time, with at most `(time_since_last_checkpoint + reaper_interval)` of work lost across any number of worker failures.

---

## Operational concerns

- **pgbouncer is mandatory.** Even at moderate worker counts, raw connections will exhaust Postgres. Pool from day one.
- **Postgres VACUUM tuning.** Heartbeat writes are HOT updates → no index churn, but autovacuum settings on the `jobs` table should be aggressive (low scale factor) to keep dead-tuple bloat in check.
- **Object storage lifecycle.** Checkpoint blobs accumulate. Apply a retention policy: keep latest N checkpoints per job; delete blobs for terminal jobs after retention window.
- **Observability minimums:**
  - per-class queue depth, running count, vs floor
  - dispatch latency (queued → running)
  - heartbeat-miss rate
  - preemption count and lost-work histogram
  - retry rate by job type, dead-letter rate

---

## Glossary

Terms used throughout this document, in the order they tend to come up.

### Lease
A **time-bounded claim** a worker holds on a job. Stored as `lease_expires_at` on the job row. The worker must renew (push the timestamp forward) before it expires; if it doesn't, the claim becomes invalid and the job is reclaimed. Liveness is *proven by writing*, not checked by an external watcher.

### Heartbeat
The **renewal write** a worker performs every `heartbeat_interval` (e.g., 10s) to extend its lease. Two values matter together: heartbeat interval (how often) and lease duration (how long each renewal lasts). Rule: `lease_duration > 2 × heartbeat_interval`, so one missed beat (network blip, GC pause) doesn't lose the job.

### Reaper
A **periodic background process** that scans for expired leases and re-queues the abandoned jobs. It's the actor that converts "lease expired" (a passive timestamp) into "job back in queue" (an active state change). Without a reaper, expired leases just sit there inert. Implementation: usually a goroutine in every worker, firing every ~30s, running one idempotent UPDATE.

### Fencing
The **defensive check on every state-modifying write** that ensures a worker whose lease has expired cannot continue mutating the job — even if the worker doesn't yet know it was kicked. Implemented by including `worker_id = $me AND lease_expires_at > now()` in every UPDATE's WHERE clause. If 0 rows are affected, the worker has been fenced out and must abort.

### Cooperative checkpointing
A **state-preservation strategy where the simulation code itself periodically writes its domain-specific state** (step number, particle positions, RNG state, etc.) to durable storage at points it declares as consistent. Resume = load that state and continue. Trade: requires sim authors to implement save/resume; in exchange, the checkpoints are small, robust, portable, and provably consistent.

### Container snapshot
A **state-preservation strategy where the OS/runtime captures the entire process state** (memory, registers, file descriptors) into an opaque image. Tools: CRIU, `docker checkpoint`, Firecracker. Trade: zero application changes, but state is large, fragile (kernel/library coupled), and may capture mid-write inconsistency. We don't use this — see the comparison in "Why these choices."

### Floor (reserved capacity)
The **minimum number of workers guaranteed to a priority class** at all times. Configured per class (`floors.high = 60`, `floors.low = 10`). Enforced as a hard scheduler invariant: no dispatch, downgrade, or preemption decision may push `running_count[class]` below `floor[class]`. The floor is what carries the starvation-freedom guarantee — not the priority field.

### Downgrade
**Opportunistic borrowing of capacity downward.** When a class's queue is empty, workers nominally serving that class may pick up work from a lower-priority queue so capacity isn't wasted. Borrowed work commits the worker to running it; if higher-priority demand returns and the floor becomes unmet, preemption restores the borrowed slot.

### Preemption
The **forced pause of a running job to free a worker for higher-priority work.** In this system, preemption exists to *restore a violated floor* — not as a special power for SLA-critical jobs. Always cooperative (sends a `pause` signal, sim checkpoints at next boundary), governed by multiple rules (floor invariant, per-job preempt count cap, min runtime, bounded lost work, system-wide rate limit).

### Preempt-eligible
A **flag on a job** indicating it has opted in to *being a victim candidate* if downgrade has caused its class to over-allocate and a floor needs restoring. Critically, this is opt-in to *being paused*, not permission to *do* the pausing. Default is `false`.

### Aging
**Effective-priority boost based on time spent waiting**, computed as `effective_priority = base_priority + (now - submitted_at) * age_factor`. Bounds individual wait time within a class. Prevents the pathology where newer jobs of the same class keep jumping ahead of one specific old job indefinitely.

### Idempotency (in this system)
The property that **executing the same job step more than once produces the same result.** Required because lease-based liveness is at-least-once: a fenced worker may have done some work that's about to be redone by the next worker. Combined with checkpoints, this gives "effectively-once" semantics — work between checkpoints may be redone, but committed checkpoints are never duplicated or skipped.

### Idempotency key
A **client-supplied identifier on a submit request** that lets the server safely deduplicate retries. If the client sends the same request twice (e.g., a network blip caused an unclear response), reusing the same key returns the existing job instead of creating a duplicate. Scoped per user via `UNIQUE (user_id, idempotency_key)` so one user's keys don't collide with — or leak access to — another's. Solves the *cooperation* case (honest client, lost response); does **not** defend against misbehaving clients (that's auth + quotas). Industry standard pattern (Stripe, AWS, etc.).

### user_id
The **identity of who submitted a job**, derived from the API's auth context (session, API key, service account — whatever auth resolves to). Stored on `jobs.user_id`. Load-bearing for: scoping idempotency keys, applying per-user quotas, enforcing tier-based authorization on privileged fields like `priority_class` and `preempt_eligible` (which the server should derive from the user's tier rather than trust the request body).

### Dead letter
A **terminal state for jobs that have exhausted retries or failed deterministically.** Distinguishes "we tried, it really doesn't work" from "transient blip, will retry." Dead-lettered jobs are not retried automatically — they require human inspection. Counterpart to `failed`, which can mean either.

### Backpressure
The **mechanism by which the system rejects new submissions when overloaded**, rather than accepting them into an unbounded queue. Implemented as admission watermarks: API returns 503 when `count(status='queued') > high_watermark`, resumes accepting at `low_watermark`. Bounded intake is how systems survive sustained overload instead of melting.

---

## Deferred to Level 3

- LLM endpoint that decomposes a natural-language goal into a DAG of concrete sub-jobs.
- Execution of that DAG. The `job_dependencies` table and the dependency-aware dispatch query (already in Worker loop step 1) are the foundation; orchestration, artifact handoff, and output evaluation are the open design questions.
- Output quality evaluation (LLM-as-judge vs. schema/smoke checks vs. dedicated verifier sub-jobs).

These build directly on Level 1+2 — no new execution engine — but the planning, evaluation, and failure-handling stories deserve their own design pass.
