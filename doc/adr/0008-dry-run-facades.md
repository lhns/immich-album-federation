# 0008 — Dry run is a read-only facade, not scattered flag checks

## Context
The first implementation threaded an `applyWrites` flag through every function and guarded
each mutating call with it. A review found gaps: annotation discovery wrote pair rows,
retention pruned, and rearm consumed keys during what the user believed was a preview.

## Decision
When not applying, wrap the Immich API and the repository in read-only facades
(`DryRunImmichApi`, `DryRunSyncRepository`) *before* any work starts. Reads pass through;
writes become logged no-ops. The rest of the code runs unconditionally.

## Consequences
- A preview cannot mutate anything even if a future code path forgets a check — the
  guarantee is in the wiring, not in discipline.
- Previews are complete rather than zeroed out: the full plan is walked and reported
  ("would upload 42", "would remove 3") without transferring a byte.
- Dry runs still record run rows, observations, and events for audit, because those are
  marked `dry_run` and can never become a baseline.
- Admin actions outside the facades (rearm, unblock, retention) need explicit dry-run
  handling, which they have.

## Rejected alternatives
- **Per-call flag checks.** Demonstrably leaky; every new call site is a chance to forget.
- **A separate read-only code path.** Would drift from the real one and stop being a
  faithful preview.
