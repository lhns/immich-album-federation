# 0006 — Deletion means album removal plus provenance-gated trash, never a hard delete

## Context
"Delete" is ambiguous in Immich: removing a photo from an album leaves the asset in the
library, while deleting the asset removes it everywhere. Mirroring the wrong one either
leaves libraries full of orphans or destroys originals.

## Decision
Propagating a deletion means **removing the image from the mirrored album**. Additionally,
if the copy being removed was created by this tool (`uploaded_asset` provenance), is not
favorited or archived, and is in no other album, it is moved to the **trash**
(`force=false`). Hard deletes are never issued. Every destructive action is recorded in
`deletion_log`.

## Consequences
- Album mirroring stays reversible: Immich's trash retention is the recovery window, and
  album membership can simply be re-added.
- Libraries do not silently accumulate orphaned copies of removed photos.
- Live-photo motion videos are reclaimed with their still, since they are never album-linked
  and would otherwise leak.
- Assets the tool did not create are never trashed, even when they are removed from an
  album.

## Rejected alternatives
- **Album removal only.** Every propagated deletion would leave a copy in the sync user's
  library forever.
- **Hard delete (`force=true`).** No recovery window; a single logic error would be
  unrecoverable.
