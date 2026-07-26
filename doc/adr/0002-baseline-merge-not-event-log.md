# 0002 — Baseline 3-way merge instead of an event log with latest-wins

## Context
Two-way sync needs to distinguish "this photo was never here" from "this photo was deleted
here". The obvious design is an event log per album (added/removed with timestamps) that is
replayed onto the other side, resolving conflicts by latest timestamp.

## Decision
Keep the **full album state** of the last successful apply run as a baseline, and each run
diff both sides against it. Adds and removals follow from the diff. No timestamps or clocks
take part in any decision. The event table remains as an append-only audit ledger, not as
the replay mechanism.

## Consequences
- Immune to clock skew between instances, and to the fact that a periodic scanner cannot
  know *when* something happened, only that it changed since the last run.
- Decisions are a pure function of (baseline, both current states, tombstones), which makes
  the planner exhaustively unit-testable without fakes.
- Requires storing one row per asset per side per run, which retention then bounds.

## Rejected alternatives
- **Event log with latest-wins.** Needs trustworthy ordering across instances, which a
  polling tool cannot provide; replay also compounds errors, since one mis-recorded event
  keeps being replayed.
