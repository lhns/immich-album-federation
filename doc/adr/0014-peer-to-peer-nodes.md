# 0014 — Every participant runs a node; nobody holds anyone else's keys

## Context
Until now one operator ran the service and everyone else handed over an Immich API key. The
consequences were not subtle: the host could read, add to and delete from every participant's
library indefinitely, access control was the host's config file rather than each
participant's decision, and the group token was a bearer secret that anyone who learned it
could use. ADR 0004's sync user existed largely to bound what a *foreign* operator could do,
which is why synced photos landed in a robot account instead of the owner's own timeline.

That model is fine among people who already trust each other completely. It is the wrong
default for sharing an album with a friend.

## Decision
Federation is peer to peer. Each participant runs their own node, holding credentials only
for its own Immich. Nodes connect directly to each other, and each one decides for itself
which albums it federates, which peers may join them, and which local account its uploads
belong to.

Existing pair sync is unchanged and keeps working: one operator with several of their own
instances has no reason to run several nodes. Federation is an addition, not a migration.

## Consequences
- No participant can act on another's Immich. The blast radius of a compromised node is that
  node's own library plus whatever it was legitimately shown.
- Access control becomes local and per group, checked on every request rather than per
  connection.
- Each node needs its own database, and its identity lives in it.
- Peers must be able to reach each other, which is what iroh's hole punching and relays are
  for (ADR 0017).
- Two code paths now perform destructive writes, so they were unified behind one
  `WriteJournal` rather than allowed to drift.

## Rejected alternatives
- **Keep the central model, add scopes to API keys.** Immich's keys are not scoped finely
  enough, and it would still be the host's configuration deciding what a participant's
  instance permits.
- **A shared hosted broker.** Reintroduces a party that sees everything, plus the cost of
  running it.
- **One node, several Immich accounts.** Does not help: the credentials still live in one
  place under one operator's control.

## Supersedes
Parts of [0004](0004-sync-user-only.md) — the sync user is now a choice rather than a
requirement, see [0019](0019-own-timeline-mode.md) — and parts of
[0011](0011-single-config-file.md), since foreign API keys in one operator's config are
exactly the model being replaced.
