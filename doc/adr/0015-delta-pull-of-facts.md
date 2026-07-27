# 0015 — Nodes exchange CRDT facts by delta pull, not activity messages

## Context
Once nodes are peers, they need a way to tell each other what changed. The obvious candidates
are the federation protocols that already exist, or a plain CRUD API over the album.

The requirement is narrow and unusual: the participants are a handful of known machines, the
payloads are private photos, the interesting event is a *deletion* whose meaning depends on
ownership (ADR 0007), and the whole thing must converge without a coordinator and without
clocks.

## Decision
Each node publishes facts about its own copies and pulls its peers' facts as a delta since a
per-peer cursor. The merged view decides what should be in the album. There is no push, no
activity stream, and no message ordering to preserve.

Cursors make this cheap: a peer asks for everything after the sequence number it last saw,
and `since = 0` re-pulls full state, which doubles as the repair path when a cursor is lost.
Delta-state anti-entropy in this shape is Almeida, Shoker & Baquero (arXiv:1603.01529).

## Consequences
- Convergence needs no delivery guarantees. A missed cycle is caught up by the next pull.
- An offline node costs nothing: its peers keep converging and pick it up later.
- Full repair is a slower version of the normal path rather than a separate mechanism, so it
  stays tested by construction.
- Polling has latency: changes propagate on the next cycle rather than immediately. For photo
  albums that is acceptable, and it avoids a push channel that would need its own
  authentication, retries and deduplication.

## Rejected alternatives
- **ActivityPub.** Authentication is unspecified in the core spec and in practice split
  between draft-cavage HTTP signatures and RFC 9421, with "double-knocking" to support both.
  It brings JSON-LD, has no real media story (PeerTube ships files out of band for exactly
  this reason), and offers no convergence guarantee — it is a delivery protocol. Private
  photos on a protocol designed for public broadcast is a liability we would rather not build
  around.
- **Matrix.** Would work, and brings state resolution with clock-based tiebreaks plus a
  homeserver's operational weight. Both are large costs to import for a handful of peers
  exchanging album membership.
- **Plain CRUD over the album.** Reinvents conflict resolution as ad-hoc rules, precisely the
  mistake ADR 0002 already rejected for the local case.
- **Push instead of pull.** Requires every node to be reachable whenever a peer changes
  something, plus retries and deduplication. Pull needs only that a node is reachable when
  someone asks it.
