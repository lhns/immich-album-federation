# 0004 — The tool acts only as a dedicated sync user; sharing is the opt-in

> **Partly superseded by [0014](0014-peer-to-peer-nodes.md) and [0019](0019-own-timeline-mode.md).**
> A federation node holds only its own credentials, so the sync user became a choice rather
> than a requirement. It remains the default for pair sync.


## Context
The tool needs credentials on every instance. Using an owner's (or admin's) API key gives
it the run of the whole library, and makes "which albums participate?" a configuration
question that has to be maintained separately from the albums themselves.

## Decision
Each instance gets a dedicated user (e.g. `immich-sync`) whose API key the tool uses. An
album participates only when a real user **shares it with that sync user**.

## Consequences
- The tool can only ever see albums that were deliberately shared with it; revoking the
  share cuts it off immediately.
- Everything the tool uploads is owned by the sync user, which makes provenance and
  cleanup unambiguous and keeps the tool from ever deleting user-owned content.
- Mirrored uploads count against the sync user's quota, which admins must size.
- Immich only lets an album owner remove other users' assets, so removals of owner-native
  content are skipped best-effort (see 0007 for how ownership became the explicit model).

## Rejected alternatives
- **Personal or admin API keys.** Larger blast radius, no per-album opt-in, and cleanup
  could not distinguish tool-created copies from the user's own photos.
