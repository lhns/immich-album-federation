# 0010 — Separate state and audit retention, with a never-deleted set

## Context
The tool writes a full album snapshot per run, plus events, tombstones, provenance and a
deletion log. Left alone, snapshots grow without bound; pruned carelessly, the merge loses
the data it depends on. A review found exactly that: retention could evict the baseline
after enough dry runs, which would silently resurrect deleted photos.

## Decision
Classify every table by lifecycle:
- **Never deleted**: active (unresolved) tombstones, the current baseline run's
  observations, `uploaded_asset` provenance, and `deletion_log`.
- **State, count-based**: `asset_observation` beyond the newest K runs per pair
  (`IMMICH_SYNC_OBSERVATION_KEEP_RUNS`), pruned only during apply runs, with the baseline
  run exempt unconditionally.
- **Audit, time-based**: old `sync_run` rows (cascading their events) and *resolved*
  tombstones older than `IMMICH_SYNC_AUDIT_RETENTION_DAYS`, never touching a pair's current
  baseline run or anything still running.

Orphan cleanup of the sync user's library is opt-in per peer with a deliberately **short**
age gate (default one day) and no per-pass cap.

## Consequences
- Correctness state cannot be pruned away; only history can.
- `deletion_log` and `uploaded_asset` survive run pruning via `ON DELETE SET NULL`, so the
  permanent record of destructive actions outlives its run.
- The short cleanup gate means the operator sees cleanup happen while they are watching,
  rather than being surprised by a bulk pass weeks after enabling the flag; the guard stack
  (not the delay) is what makes it safe.

## Rejected alternatives
- **One retention policy for everything.** Cannot express "this row is an input to the next
  decision" versus "this row is history".
- **A long cleanup age gate.** Relocates the risk to a moment nobody is watching.
