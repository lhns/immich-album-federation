# 0007 — An image leaves non-owners only when every owner has deleted it

## Context
Mirroring photos is non-destructive; mirroring *deletions* is not. Early versions
propagated any removal detected against the baseline, which made deletion depend on who
happened to delete first rather than on who the photo belongs to. In practice the sync
user's Immich permissions hid the problem: an album editor may only remove assets it owns,
so removals of other people's content silently failed and the tombstone stayed active.
That accident produced roughly the right behavior for two peers and the wrong behavior for
three, where a co-owned image deleted by one owner was removed by the pairs whose other
side was a non-owner and re-added by the pairs that still saw an owner (flapping).

Two facts make a principled model possible without new bookkeeping:
- an asset is either **native** (a real user contributed it on that instance) or a
  **synced copy** (this tool put it there), and the distinction is derivable from
  `uploaded_asset` provenance plus the asset's owner;
- album membership is fetched per run anyway, so ownership can be evaluated across a whole
  **ownership group** — every album transitively linked by enabled pairs.

## Decision
The **owners** of an image are the group members holding a native copy of it.

- An image is removed from non-owners only once **every** owner has deleted it.
- Deleting a **synced copy** is a local decision: the image is **blocked** on that member
  (an active tombstone) and nothing propagates. Only an explicit
  `--unblock=<assetId>` / `IMMICH_SYNC_UNBLOCK` lifts it — a peer re-adding the image does
  not resurrect it.
- An owner deleting while another owner still holds the image is a **withdrawal**
  (`reverted`): nothing propagates and the image flows back from the remaining owner.
  Deleting the (now synced) copy again blocks it, which makes "withdraw" and "I don't want
  this at all" two distinct, discoverable steps.
- The tool never removes native assets. Removals only ever target synced copies.
- Adds require the image to be owned somewhere in the group, so copies of an image that no
  longer has an owner stop circulating between non-owners.
- Removals stay **event-driven**: only a removal detected in the current run's diff can
  propagate. Ownership acts as a veto, never as a driver.
- Classification is recorded on `asset_observation.synced` when the asset is observed,
  because a removed asset can no longer be asked who owned it.

## Consequences
- Deletion semantics are explainable in one sentence and generalize to any number of peers.
- Blocking gives every member a local veto without affecting anyone else, at the cost of a
  manual unblock step (by asset id — the id the Immich URL bar shows).
- A member **leaving** a group (its token removed, its pairs disabled) deletes nothing:
  absence of ownership evidence is not deletion evidence. Their photos stay where they are
  and simply stop spreading to new members.
- Provenance gaps degrade safely. If a synced copy cannot be recognized (an upload retry
  whose first attempt succeeded reports `duplicate` and records nothing), the copy counts
  as native: that peer looks like an extra owner, so deletions stop propagating rather than
  deleting too much.
- The circuit breaker still counts every removal, so a mass disappearance is reviewed by a
  human whether it was native content or synced copies.

## Rejected alternatives
- **Invariant-style cleanup** ("remove every synced copy nobody owns"). Elegant, but it
  treats *invisible* ownership as *deleted* ownership: a peer that left the group, was
  paused, or was unreachable would cause its photos to be swept from everyone else.
- **Tracking contributors explicitly** (a per-image owner list in the database).
  Unnecessary: provenance plus asset ownership already answers the question, and a
  redundant list would drift from reality.
- **Excluding synced-copy removals from the circuit breaker** to avoid a false quarantine.
  The false quarantine came from recording observations *before* applying the plan, so the
  tool's own removals reappeared as user deletions; that root cause was fixed instead.
- **Weakening blocks so a peer's re-add lifts them.** It would silently resurrect content a
  user deliberately deleted.
