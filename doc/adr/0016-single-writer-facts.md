# 0016 — One writer per key: facts are a single-writer CRDT

## Context
Merging state from several nodes usually means deciding who wins. Every mechanism for
deciding — timestamps, vector clocks, last-writer-wins — either needs synchronised clocks or
produces a winner that is sometimes wrong in a way the user notices. For photo albums the
wrong resolution is either a deleted photo coming back or someone else's photo disappearing.

ADR 0007 already fixed the local semantics: an image leaves non-owners only once every owner
has deleted it. The question here is how to carry those semantics between independent nodes.

## Decision
Every node writes only its own facts about each photo — `owned`, `present`, `blocked`, keyed
by content checksum. Nobody writes anybody else's. Merge is then a pointwise join:

```
owners(C)  = { n : fact(n, C).owned }
desired(C) = owners(C).nonEmpty && !myBlocked(C)
```

This is the single-writer principle in CRDT composition (Enes, Almeida & Baquero, PMLDC 2017).
Because no key has two writers, there is no conflict to resolve, no clock anywhere, and merge
is associative, commutative and idempotent by construction.

## Consequences
- Convergence is structural rather than tested-and-hoped, though `FactsSuite` pins
  order-independence and idempotence anyway.
- The ADR 0007 deletion matrix is reproduced exactly, so the same user action means the same
  thing whether albums are linked as a pair or federated as a group. Both matrices are pinned
  by tests precisely so they cannot drift apart.
- `blocked` is deliberately local: it stops a photo returning here without deleting anything
  anywhere else. That asymmetry is the whole point of ownership-aware deletion.
- Storage is one row per (node, photo) per group. Peer facts are kept verbatim rather than
  folded into a merged view, so a peer leaving cannot leave residue with no author.

## Rejected alternatives
- **Add-wins set (AWSet / OR-Set).** The standard choice, and wrong here: add-wins means a
  peer re-adding a photo resurrects one that was deliberately deleted, contradicting ADR 0007
  and producing exactly the "why is this back?" surprise this project exists to avoid.
- **Remove-wins.** The mirror problem: one participant's delete silently destroys everyone's
  copy.
- **Last-writer-wins with timestamps.** Needs clocks we do not have and cannot trust across
  independent machines.
- **Merkle or range-based reconciliation** (as in Willow). Better asymptotics for very large
  sets and unnecessary at album scale; the cursor delta is simpler to reason about. It stays
  the escape hatch if fact volume ever justifies it.
