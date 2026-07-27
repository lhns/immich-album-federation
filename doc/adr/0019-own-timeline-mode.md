# 0019 — Synced photos may land in the user's own timeline

## Context
ADR 0004 made the tool act only as a dedicated sync user. The reasoning was sound for the
central model: a foreign operator held the API key, and confining it to a robot account
bounded what that operator could touch.

The cost lands on the person using Immich. Photos a friend shares arrive owned by
`immich-sync` rather than by them, so they are not in their timeline, not in their memories,
and not treated as theirs by anything in Immich that cares about ownership. The first thing a
real user asked for was for shared photos to simply appear in their own library.

With federation (ADR 0014) the original reason is gone: the key is held by the participant's
own node, on their own machine. Confining it protects them from nobody.

## Decision
A node's Immich connection may use a personal API key. Uploads then land in that user's own
timeline, owned by them.

The dedicated sync user remains fully supported and stays the default for pair sync, where a
foreign operator may still hold the key. This is a per-node choice, not a global change.

## Consequences
- Shared photos behave like the user's own photos, which is what people expect.
- Classification loses one of its two signals. Native versus synced is normally decided by
  `uploaded_asset` provenance **plus** `ownerId == syncUser`; in own-timeline mode the owner
  check disappears and provenance stands alone.
- The degradation is safe in the direction that matters. A provenance gap makes a synced copy
  look native, and a native copy is never removed — so the failure mode is a photo that stops
  propagating its deletion, not a photo that gets deleted. ADR 0006's rule that only assets
  with provenance are ever trashed still holds.
- Provenance therefore becomes load-bearing in a way it was not before. It is recorded
  immediately on upload, before album membership, so a crash cannot lose it.
- A user who deletes a synced photo from their own library, rather than from the album, is
  indistinguishable from one who never had it. That is already true today.

## Rejected alternatives
- **Keep the sync user everywhere.** Simple and safe, and it means the feature people
  actually asked for cannot exist.
- **Reassign ownership after upload.** Immich has no API for changing an asset's owner.
- **Upload as the user, then track ownership out of band.** That is what provenance already
  is; a second mechanism would just be another thing to keep consistent.
