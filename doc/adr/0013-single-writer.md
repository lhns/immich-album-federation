# 0013 — One writer per database; pairs sharing an album are serialized

## Context
Concurrency exists at three levels: several pairs per cycle, parallel transfers within a
pair, and potentially several processes against one database. Album state is fetched, then
diffed, then mutated, so overlapping writers on the same album could interleave and produce
decisions from stale snapshots.

## Decision
- **Within a process**: cycles are strictly sequential (the interval sleep starts only after
  every pair of the cycle has finished), so a pair can never overlap itself. Ownership
  groups run concurrently; within a group, pairs sharing an album endpoint are serialized by
  ordered per-endpoint locks (deadlock-free because lock sets are acquired in canonical
  order). Transfers inside a pair run with bounded parallelism.
- **Across processes**: exactly one instance of the tool per database, documented rather
  than enforced. `INSERT` + `SELECT MAX(id)` for run ids and update-then-insert upserts rely
  on it.
- Crash artifacts are repaired at startup: runs left in `running` are marked `aborted`.

## Consequences
- No two writers ever touch the same album concurrently in a normal deployment.
- A second concurrent process would be unsafe (id races) — hence the explicit README note.
- Ox virtual threads make the blocking HTTP client cheap, so bounded parallelism needs no
  async plumbing.

## Rejected alternatives
- **Postgres advisory locks** for cross-process safety. They do not exist in H2 (which the
  test suite runs on) and session-scoped locks interact badly with connection pooling; the
  single-writer rule is simpler and sufficient for a self-hosted tool.
- **Fully sequential execution.** Simple, but a slow peer would stall every other pair.
