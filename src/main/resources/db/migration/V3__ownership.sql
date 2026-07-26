-- Ownership-aware deletion: an asset is a "synced copy" (this tool put it there) or
-- "native" (a real user contributed it on that instance). Removals only ever target
-- synced copies, and an image leaves non-owners only once every owner has deleted it.

-- Classification must be captured while the asset still exists: a removed asset cannot
-- be asked who owned it afterwards.
ALTER TABLE asset_observation ADD COLUMN synced BOOLEAN NOT NULL DEFAULT FALSE;

-- Backfill from provenance so existing baselines keep an accurate history. The peer of
-- an observation is the pair's left/right peer depending on the side.
UPDATE asset_observation o
SET synced = TRUE
WHERE EXISTS (
  SELECT 1
  FROM uploaded_asset u
  JOIN album_pair p ON p.id = o.pair_id
  WHERE u.asset_id = o.peer_asset_id
  AND u.peer_id = CASE WHEN o.side = 'left' THEN p.left_peer_id ELSE p.right_peer_id END
);

-- New tombstone resolutions:
--   'reverted'  -> an owner withdrew its copy but another owner still holds the image,
--                  so nothing propagated and the image flows back
--   'unblocked' -> a local block was lifted via --unblock/IMMICH_SYNC_UNBLOCK
ALTER TABLE tombstone DROP CONSTRAINT tombstone_resolution_chk;
ALTER TABLE tombstone
  ADD CONSTRAINT tombstone_resolution_chk
  CHECK (resolution IS NULL OR resolution IN
    ('propagated', 'converged', 'readded', 'add_wins', 'rearmed', 'reverted', 'unblocked'));
