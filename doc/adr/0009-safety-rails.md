# 0009 — Additive first run, circuit breaker, quarantine, one-shot rearm keys

## Context
The dangerous failure mode of two-way sync is not a missed photo but a deletion storm: a
misconfigured link, an emptied album, or an API hiccup that looks like "everything was
deleted" can propagate to every peer.

## Decision
Layered rails, all on by default:
- **Additive-only first run** after linking or re-arming (`force_additive`): removals are
  recorded for audit but never applied, so an empty album linked to a full one can only
  ever be filled.
- **A failed fetch fails the run.** Albums are read before a run is opened and any error
  aborts, so an HTTP failure can never be recorded as an empty album.
- **Dry runs never become a baseline** (only successful non-dry runs do).
- **Circuit breaker**: if one side loses more than a threshold (absolute count or fraction
  of its baseline; per-pair, per-peer or global) in a single run, the pair is
  **quarantined** and nothing is applied.
- **One-shot rearm keys**: a quarantine logs a random key; supplying it via
  `IMMICH_SYNC_REARM` (or `--rearm=<pair>`) clears the quarantine and re-arms additively.
  The key is consumed, and a new trip mints a new one.

## Consequences
- Accidents stop at the first affected pair, with a human in the loop before anything is
  applied.
- A leftover `IMMICH_SYNC_REARM` in a compose file is harmless, which is what makes the
  docker workflow usable.
- Quarantined pairs stay excluded from later runs until re-armed, so a forgotten incident
  fails closed.

## Rejected alternatives
- **Trusting the merge logic alone.** Correct logic does not protect against wrong inputs.
- **Pair-name-based rearm only.** Convenient but re-armable by accident and by stale
  configuration; the one-shot key ties the action to a specific incident.
