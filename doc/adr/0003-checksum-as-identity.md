# 0003 — Content checksum as the cross-instance identity of an image

## Context
Asset ids are per-instance. The same photo uploaded independently on two servers has two
unrelated ids, and a photo re-uploaded on one server changes id. Sync needs a stable notion
of "the same image" across instances and across time.

## Decision
Identify images by their content checksum (SHA-1, as Immich reports and deduplicates by),
and keep asset ids only for API calls against the instance that owns them.

## Consequences
- Two users who happen to add the same photo on both sides converge instead of duplicating.
- Delete-and-reupload of the same content is recognized as the same image.
- Duplicate checksums within one album are possible (a native copy and a synced copy of the
  same content) and every rule has to handle that case explicitly.
- Immich deduplicates per owner, so a same-instance group still stores one copy per user.

## Rejected alternatives
- **Asset id mapping tables.** Fragile across re-uploads, and they cannot recognize
  independently contributed identical content as one image.
