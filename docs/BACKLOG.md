# Noisia — Workload Backlog

Backlog of new "slow / escalating" workload generators for noisia.

These differ from the existing acute workloads (`deadlocks`, `failconns`, `forkconns`,
`idlexacts`, `rollbacks`, `tempfiles`, `terminate`, `waitxacts`) in both purpose and UX:
they are meant as **teaching material** for senior DBAs training juniors — build a stand,
generate load, watch the system march toward an extreme limit, discuss symptoms and fixes.

## Design principles for slow generators

- **Escalate to a hard limit, not to a tidy target.** noisia's character is to keep
  applying pressure until something breaks: OOM, disk full, 100% CPU / IO. There is no
  "goal reached, stop" — the only finish line is the system's failure point.
- **Self-report only, no system-state polling.** noisia reports what *it* produced
  (volume generated, rate, load uptime), not the database's internal state. Rationale:
  at the moment of catastrophe the DB is often unreachable (backend killed, instance
  restarting, disk full) and any state monitor goes blind — but noisia's own log
  survives the crash and remains the only witness. System monitoring is the job of
  pgcenter / pgSCV, not noisia.
- **Escalation panel, not a percent bar.** The limit is set by host hardware, which the
  self-report model does not know, so there is no meaningful "X%". Instead show an
  escalation dashboard: accumulated volume + current rate + load uptime.
  Example: `WAL: 4.2 GB ▲ 180 MB/s · 3m12s`.
- **Pre-seeding where needed.** Some generators need a pre-populated dataset before the
  escalation phase; reuse the existing seeding approach.
- **Each generator ships via ai-sdlc:** user-spec → tech-spec → decomposition → implementation.

Each entry below is sized to be expanded into a user-spec.

---

## Priority 1 — Memory → OOM

### backend-killer
- **Limit pushed:** server memory → OOM killer.
- **Mechanism:** a single session accumulates a giant result in backend-local memory
  (e.g. `array_agg` / `string_agg` over a large table, or a huge in-memory hash) so the
  backend RSS climbs without bound.
- **Self-report:** rows/bytes accumulated by the workload, growth rate, load uptime.
- **Symptoms to teach:** one backend's RSS skyrockets, OOM killer reaps it, and because
  the postmaster treats an OOM-killed child as a crash, the **whole instance restarts** —
  "one query took down the database". Hard to predict from the query text alone.
- **Remediation discussion:** memory accounting per backend, `work_mem` sizing,
  cgroup / `vm.overcommit_memory`, query review, statement limits.
- **Notes:** flagship of the slow line; technically the most interesting and the best
  proving ground for the self-report mechanism.
- **Status:** implemented (prepared-statement / plan-cache leak variant). Verified end-to-end on a
  stand: cgroup `CONSTRAINT_MEMCG` OOM of the backend → instance restart → climax line logged.
- **Follow-up ideas:**
  - ~~Optionally `EXECUTE` each prepared statement once~~ — **done:** every `PREPARE` is now
    unconditionally followed by one `EXECUTE` (no flag). `PREPARE` caches only the parse/rewrite tree;
    the first `EXECUTE` builds and caches the generic plan too (these statements take no bind args, so
    the generic plan is used immediately), roughly doubling per-statement memory and reaching OOM sooner.
  - ~~Document/observe that with swap enabled the approach degrades (panel rate → `0/s`) instead of a
    prompt OOM~~ — **done:** captured in `docs/workloads/backend-killer.md` ("Disable swap" tip).

## Priority 2 — Disk → full

### slot-bloat (stuck replication slot)
- **Limit pushed:** disk → `pg_wal` fills the filesystem.
- **Mechanism:** create a replication slot and never consume it, while driving write
  traffic; WAL the slot pins cannot be recycled and accumulates without bound.
- **Self-report:** WAL bytes generated since the slot was created, generation rate, uptime.
- **Symptoms to teach:** `pg_wal` grows relentlessly, checkpoints don't free space,
  eventually disk full → instance cannot write → crash. Cause is non-obvious to juniors.
- **Remediation discussion:** inactive slot detection, `max_slot_wal_keep_size`,
  dropping orphaned slots, monitoring `pg_replication_slots`.

### wal-flood
- **Limit pushed:** disk / IO via raw WAL volume.
- **Mechanism:** many small, fast write transactions; optionally amplify via
  full-page-write conditions (writes right after a checkpoint).
- **Self-report:** WAL bytes generated, transactions/s, uptime.
- **Symptoms to teach:** WAL volume spikes, archiver/replication pressure, IO saturation.
- **Remediation discussion:** WAL tuning, batching, checkpoint configuration.
- **Notes:** kept separate from `checkpoint-storm` (different mechanism: fsync pressure vs raw WAL
  volume); FPI/checkpoint-storm amplification is shown only as an observable side effect, not a mode.
- **Status:** implemented (003-feat-wal-flood). `--jobs` parallel UPDATE-churn over disjoint ranges,
  per-worker connection, no slot; self-reports `payload-written`. Verified by unit + testcontainers
  integration tests; real disk-full is a manual stand demo (env-dependent), not CI.

## Priority 3 — CPU → 100%

### hot-row-contention
- **Limit pushed:** CPU via lock-manager / LWLock contention.
- **Mechanism:** many concurrent sessions hammer `UPDATE` on the *same* row.
- **Self-report:** update attempts/s, sessions, uptime.
- **Symptoms to teach:** CPU pegged, TPS collapses, yet no classic blocking is visible —
  the cost is contention, not waiting. Counterintuitive for juniors.
- **Remediation discussion:** access pattern redesign, sharding hot rows, queue/batch.
- **Status:** implemented (004-feat-hot-row-contention). `--jobs` workers SHARE `--hot-rows` foci
  (worker `i` → row `(i mod hot_rows)+1`, default `hot_rows = max(1, jobs/10)`); autocommit UPDATE
  serializes on row-lock / `LWLock:BufferContent`. The deliberate inverse of `wal-flood` (shares rows
  instead of partitioning); `validate()` guards `jobs >= 2*hot_rows` (anti-self-defeat). Honest
  contract: degradation (CPU saturation / TPS collapse observed externally), **not** instance death —
  no PANIC/restart climax in the log. Verified by unit + testcontainers integration (incl. a
  shared-contention test proving rows are shared under `>= jobs` live backends); real CPU saturation is
  a manual stand demo, not CI.

### seqscan-storm
- **Limit pushed:** CPU / IO via repeated full scans.
- **Mechanism:** queries that bypass indexes (or force exploding nested loops) over large
  tables.
- **Self-report:** queries issued, rows scanned, uptime.
- **Symptoms to teach:** CPU/IO saturation, buffer cache churn, plan-driven meltdown.
- **Remediation discussion:** EXPLAIN, pg_stat_statements, indexing, `statement_timeout`.
- **Status:** implemented (005-feat-seqscan-storm). Pure seq-scan variant: `--jobs` workers loop
  `count(*) WHERE payload = 0` over an un-indexed `(id PK, payload)` table; `max_parallel_workers_per_gather=0`
  per worker (skip-on-failure); best-effort cache warm-up; one-time `pg_relation_size`; self-reports logical
  bytes scanned. CPU-bound contract (IO is an optional consequence of a large `--table-size`); degradation,
  not instance death. Verified by unit + testcontainers integration (EXPLAIN proves Seq Scan, `seq_scan`
  growth, parallel-off, warm-up, jobs, cleanup); real CPU saturation is a manual stand demo, not CI.

## Priority 4 — IO → 100%

### checkpoint-storm
- **Limit pushed:** IO via constant fsync pressure.
- **Mechanism:** bursty write load that forces the checkpointer into continuous flushing.
- **Self-report:** dirty volume generated, write rate, uptime.
- **Symptoms to teach:** periodic IO stalls, latency spikes correlated with checkpoints.
- **Remediation discussion:** checkpoint tuning, `checkpoint_completion_target`,
  storage throughput.
- **Status:** implemented (006-feat-checkpoint-storm). Scattered random-id `UPDATE` churn (`--jobs` workers,
  per-worker connection) + a single serial **forcer** issuing a synchronous `CHECKPOINT` on a rows-based
  `--dirty-pct` trigger; cadence set by the forcer, **not** `max_wal_size` (kept separate from `wal-flood` per
  ADR-003-2, ADR-006-1). Panel: `dirtied=<bytes> checkpoints=<N> (<M>/min) flush=<T> elapsed=<Z>`.
  CHECKPOINT-privilege precondition (superuser or `pg_checkpoint`, honest startup fail; on managed
  PostgreSQL only where the provider grants `pg_checkpoint`, e.g. RDS). Honest contract: degradation, not
  death — the sawtooth is observed externally (pgcenter/iostat), never in noisia's log. Verified by unit +
  testcontainers integration (`checkpoints_req` growth, scattered UPDATEs, privilege gate fails fast under a
  non-superuser role, jobs honored, cleanup); real sawtooth is a manual stand demo, not CI.

---

## Optional — slow degradation (not a hard limit, but high teaching value)

These don't drive to an instant failure point; they demonstrate creeping degradation.
Keep separate from the escalate-to-failure line; include only if the teaching value
justifies the slower payoff.

### bloat-churn
- UPDATE/DELETE churn that outpaces autovacuum → measurable table/index bloat.
- Teaches pgstattuple, pg_repack, `VACUUM FULL` and why it locks.
- **Status:** implemented (008-feat-bloat-churn). A rate attack: autovacuum stays **enabled** and `--jobs`
  scattered random-id `UPDATE` churn workers (per-worker connection) outrun it by raw rate (unbounded
  `--bloat-churn.rate 0` default — a rate attack, not the horizon attack of `xmin-horizon-holder`). HOT is
  broken by an indexed `updated_at = now()` on every UPDATE (heap **and** right-edge btree bloat); churn
  touches only the lower half `[1, floor(0.5·rows)]` (`hotFraction` constant) so the live tail keeps `VACUUM`
  from truncating the file and the bloat survives the exit. Panel:
  `churned=<N> dirtied=<bytes> (<rate>/min) elapsed=<Z>` (`dirtied` = logical write pressure
  `churned × payload`, **not** server table size). No superuser / managed-friendly (RDS / Cloud SQL /
  Supabase / Neon — only connect + `CREATE` + `UPDATE`), but `pg_repack`/`pgcompacttable` may be unavailable
  there while `VACUUM FULL`/`REINDEX CONCURRENTLY` are not. **Remediable** contract — the headline is the
  post-stop repair reveal: stop noisia with `--bloat-churn.keep-table`, then `VACUUM` (reuse) /
  `VACUUM FULL` / `pg_repack` / `pgcompacttable` (shrink file) / `REINDEX CONCURRENTLY` (shrink index) repair
  the table — unlike `xmin-horizon-holder`, which is unrepairable while the holder lives. Verified by unit +
  testcontainers integration (HOT broken via `n_tup_hot_upd/n_tup_upd ≈ 0`, untouched tail, `n_tup_upd`
  growth, no-superuser success, `--jobs` honored, cleanup / keep-table); real bloat and shrink-after-stop are
  manual stand demos, not CI. Demo-guide: docs/workloads/bloat-churn.md.

### xmin-horizon-holder (long-lived transaction)
- One transaction lives for minutes holding an old snapshot, so vacuum cannot remove
  dead tuples database-wide. Distinct from `idlexacts` (those are short-lived).
- Teaches `backend_xmin`, oldest-xmin horizon, why "autovacuum runs but doesn't help".
- **Status:** implemented (007-feat-xmin-horizon-holder). One mandatory holder (raw `BEGIN ISOLATION LEVEL
  REPEATABLE READ` + `SELECT 1` pins `backend_xmin`, `txid_current()` pins `backend_xid`) on a dedicated
  connection freezes the global oldest-xmin horizon for the whole run; `--jobs` scattered random-id `UPDATE`
  churn workers (per-worker connection) manufacture dead tuples the frozen horizon makes non-reclaimable — a
  horizon attack, not a rate attack (modest `--xmin-horizon-holder.rate 3000` default). Panel:
  `held=<dur> churned=<N> (<rate>/min) holder-restarts=<n> elapsed=<Z>`; `held` resets and `holder-restarts`
  increments on a holder reconnect (one best-effort reconnect on drop). No superuser / managed-friendly (RDS /
  Cloud SQL / Supabase / Neon — only connect + `CREATE` + `SELECT`/`txid_current()`), tempered by an
  `idle_in_transaction_session_timeout` caveat that periodically kills the idle holder. Honest contract:
  degradation observed externally (`pg_stat_user_tables.n_dead_tup`, `backend_xmin`, pgstattuple, VACUUM
  verbose), **not** instance death; wraparound read-only (`database is not accepting commands to avoid
  wraparound data loss`) is a documented far-end asymptote surfacing as a churn write error, **not** a PANIC.
  Verified by unit + testcontainers integration (headline `n_dead_tup` growth, reveal `VACUUM` drains after
  stop, no-superuser success, `--jobs` honored, cleanup); real bloat / wraparound is a manual stand demo, not
  CI. Demo-guide: docs/workloads/xmin-horizon-holder.md.

### subxact-overflow (SLRU) — advanced bonus
- Savepoint abuse → SubtransSLRU contention and suboverflowed snapshots → mysterious
  global slowdown with no visible blocking.
- Obscure but impressive demo for advanced sessions.
- **Status:** deferred — **not** planned. Unlike every other workload in this backlog
  (OOM, disk-full, WAL volume, deadlocks, contention, bloat — all built on
  version-invariant mechanisms), the visible effect here depends on the specific SLRU
  implementation, which the community is actively reworking. PG17 added configurable SLRU
  cache sizes (`subtransaction_buffers` et al.) **and banked SLRU locks** (partitioned
  `SubtransSLRULock`), both of which materially soften the exact contention this demo
  relies on; PG18+ softens it further. A workload that demonstrates on ≤PG16 but quietly
  no-ops on the version a trainee actually spins up would violate the slow-line's core
  contract ("escalate to a hard limit, watch the system march toward failure") — worse
  than niche, it would be non-deterministic in a way an instructor can't explain. The
  target audience is also migrating off PG15. Revisit only if a version-stable way to
  force the effect emerges.
