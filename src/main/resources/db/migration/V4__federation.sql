-- Peer-to-peer federation: this node's identity, the peers it has paired with, the
-- groups (federated albums) it participates in, and the CRDT facts exchanged with peers.
--
-- Nothing here touches the existing pair-sync tables. A node can run local pair sync and
-- federation side by side, and an installation that never federates never populates these.
--
-- Deviation from the design note, recorded deliberately: the plan called for adding a
-- nullable group_id to sync_run/asset_observation and making pair_id nullable. Dropping a
-- NOT NULL is spelled differently in PostgreSQL (DROP NOT NULL) and H2 (SET NULL), and the
-- whole schema is deliberately dialect-portable, so federation gets its own run and
-- observation tables instead. They are small, and the alternative was an exclusive-or
-- constraint between two nullable foreign keys, which is worse to read and worse to index.

-- ---------------------------------------------------------------------------------------
-- Identity
-- ---------------------------------------------------------------------------------------

-- This node's long-term Ed25519 identity, generated on first start. One row, enforced by
-- the CHECK: the node id is the public half and is pinned by every peer that has paired
-- with us, so replacing it silently would break every peering at once.
--
-- The seed is stored base64 in TEXT rather than BYTEA: H2 and PostgreSQL disagree about
-- binary literals, and the rest of the schema already keeps checksums as text.
CREATE TABLE IF NOT EXISTS node_identity (
  id INTEGER PRIMARY KEY,
  secret_seed TEXT NOT NULL,
  public_key TEXT NOT NULL,
  created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
  CONSTRAINT node_identity_singleton_chk CHECK (id = 1)
);

-- ---------------------------------------------------------------------------------------
-- Peers
-- ---------------------------------------------------------------------------------------

-- A remote node we have paired with. public_key is the raw 32-byte Ed25519 key, base64;
-- node_id is its z-base-32 display form, the same string iroh prints, kept as a column so
-- operators can grep for what they see in logs.
--
-- The key is pinned at pairing (trust on first use). A connection presenting a different
-- key for a known node is refused rather than re-pinned: silent re-TOFU is how key
-- substitution attacks get through.
CREATE TABLE IF NOT EXISTS fed_peer (
  id BIGSERIAL PRIMARY KEY,
  node_id TEXT NOT NULL UNIQUE,
  public_key TEXT NOT NULL UNIQUE,
  label TEXT,
  enabled BOOLEAN NOT NULL DEFAULT TRUE,
  paired_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
  last_seen_at TIMESTAMP WITH TIME ZONE
);

-- Direct addresses we may dial a peer at. Learned from the invite, then refreshed over
-- established connections (hello), so a peer that changes IP recovers without re-pairing.
-- Addresses are a hint, never an identity: authentication is always the key.
CREATE TABLE IF NOT EXISTS fed_peer_address (
  id BIGSERIAL PRIMARY KEY,
  peer_id BIGINT NOT NULL REFERENCES fed_peer(id) ON DELETE CASCADE,
  address TEXT NOT NULL,
  source TEXT NOT NULL,
  last_seen_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
  CONSTRAINT fed_peer_address_source_chk CHECK (source IN ('invite', 'hello', 'manual')),
  CONSTRAINT fed_peer_address_unique UNIQUE (peer_id, address)
);

-- ---------------------------------------------------------------------------------------
-- Groups
-- ---------------------------------------------------------------------------------------

-- A federated album, from this node's point of view: the local album that participates,
-- plus the safety rails, which are per group exactly as they are per pair today.
--
-- uid is shared across all participating nodes and appears in album descriptions as
-- [sync group:<uid>]. local_album_id is this node's own album; every node has its own.
CREATE TABLE IF NOT EXISTS fed_group (
  id BIGSERIAL PRIMARY KEY,
  uid TEXT NOT NULL UNIQUE,
  peer_id BIGINT NOT NULL REFERENCES sync_peer(id) ON DELETE RESTRICT,
  local_album_id TEXT NOT NULL,
  enabled BOOLEAN NOT NULL DEFAULT TRUE,
  -- The first run of a group only adds, never removes: an empty or half-fetched baseline
  -- must not be mistaken for "everyone deleted everything".
  force_additive BOOLEAN NOT NULL DEFAULT TRUE,
  propagate_deletes BOOLEAN NOT NULL DEFAULT TRUE,
  -- Monotone sequence for this node's own facts in this group. Delta pulls ask for
  -- everything after a cursor, so this only ever moves forward.
  last_seq BIGINT NOT NULL DEFAULT 0,
  quarantined_at TIMESTAMP WITH TIME ZONE,
  quarantine_reason TEXT,
  rearm_key TEXT,
  max_removal_count INTEGER,
  max_removal_fraction DOUBLE PRECISION,
  created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
  updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
  CONSTRAINT fed_group_album_unique UNIQUE (peer_id, local_album_id)
);

-- Who else is in the group. Membership is checked on every request: being a paired peer
-- is not sufficient to read a group's facts or blobs.
CREATE TABLE IF NOT EXISTS fed_group_member (
  id BIGSERIAL PRIMARY KEY,
  group_id BIGINT NOT NULL REFERENCES fed_group(id) ON DELETE CASCADE,
  peer_id BIGINT NOT NULL REFERENCES fed_peer(id) ON DELETE CASCADE,
  joined_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
  CONSTRAINT fed_group_member_unique UNIQUE (group_id, peer_id)
);

-- ---------------------------------------------------------------------------------------
-- Invites
-- ---------------------------------------------------------------------------------------

-- One-time pairing secrets. Two separate consents, following Syncthing: pairing a node is
-- one decision, admitting it to a specific album is another, so every album link needs a
-- fresh invite even between already-paired nodes.
--
-- Only the hash is stored. The plaintext exists in the operator's terminal or log for as
-- long as they leave it there, and nowhere else; a database copy is a database leak.
CREATE TABLE IF NOT EXISTS fed_invite (
  id BIGSERIAL PRIMARY KEY,
  secret_hash TEXT NOT NULL UNIQUE,
  group_id BIGINT NOT NULL REFERENCES fed_group(id) ON DELETE CASCADE,
  created_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
  expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
  consumed_at TIMESTAMP WITH TIME ZONE,
  consumed_by_peer_id BIGINT REFERENCES fed_peer(id) ON DELETE SET NULL
);

CREATE INDEX IF NOT EXISTS fed_invite_group_idx ON fed_invite(group_id, expires_at);

-- ---------------------------------------------------------------------------------------
-- Facts
-- ---------------------------------------------------------------------------------------

-- What this node asserts about each photo in a group. This is the single-writer slice of
-- the CRDT: every node writes only its own facts and merges everyone else's by union, so
-- there is nothing to reconcile and no clock anywhere.
--
--   owned   - a native copy exists here (a real user of this instance contributed it)
--   present - the photo is currently in this node's album
--   blocked - this node deleted a synced copy and does not want it back
--
-- seq is this node's group-local sequence at the time the row last changed, which is what
-- makes delta pulls possible: a peer asks for everything after the seq it last saw.
CREATE TABLE IF NOT EXISTS fed_local_fact (
  id BIGSERIAL PRIMARY KEY,
  group_id BIGINT NOT NULL REFERENCES fed_group(id) ON DELETE CASCADE,
  checksum TEXT NOT NULL,
  owned BOOLEAN NOT NULL DEFAULT FALSE,
  present BOOLEAN NOT NULL DEFAULT FALSE,
  blocked BOOLEAN NOT NULL DEFAULT FALSE,
  seq BIGINT NOT NULL,
  updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
  CONSTRAINT fed_local_fact_unique UNIQUE (group_id, checksum)
);

CREATE INDEX IF NOT EXISTS fed_local_fact_seq_idx ON fed_local_fact(group_id, seq);

-- The same facts as last received from each peer. Kept verbatim rather than folded into a
-- merged view, so that a peer leaving or a fact being retracted cannot leave a residue
-- that no longer has an author.
CREATE TABLE IF NOT EXISTS fed_peer_fact (
  id BIGSERIAL PRIMARY KEY,
  group_id BIGINT NOT NULL REFERENCES fed_group(id) ON DELETE CASCADE,
  peer_id BIGINT NOT NULL REFERENCES fed_peer(id) ON DELETE CASCADE,
  checksum TEXT NOT NULL,
  owned BOOLEAN NOT NULL DEFAULT FALSE,
  present BOOLEAN NOT NULL DEFAULT FALSE,
  blocked BOOLEAN NOT NULL DEFAULT FALSE,
  seq BIGINT NOT NULL,
  updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
  CONSTRAINT fed_peer_fact_unique UNIQUE (group_id, peer_id, checksum)
);

CREATE INDEX IF NOT EXISTS fed_peer_fact_checksum_idx ON fed_peer_fact(group_id, checksum);

-- How far we have read each peer's fact stream. since=0 asks for everything, which is the
-- idempotent repair path if a cursor is ever lost or a peer resets its sequence.
CREATE TABLE IF NOT EXISTS fed_cursor (
  id BIGSERIAL PRIMARY KEY,
  group_id BIGINT NOT NULL REFERENCES fed_group(id) ON DELETE CASCADE,
  peer_id BIGINT NOT NULL REFERENCES fed_peer(id) ON DELETE CASCADE,
  last_seq BIGINT NOT NULL DEFAULT 0,
  updated_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
  CONSTRAINT fed_cursor_unique UNIQUE (group_id, peer_id)
);

-- ---------------------------------------------------------------------------------------
-- Runs and observations
-- ---------------------------------------------------------------------------------------

-- One row per federation cycle for a group. Same lifecycle as sync_run: 'running' until
-- it finishes, and only a successful non-dry run is eligible to become a baseline.
CREATE TABLE IF NOT EXISTS fed_run (
  id BIGSERIAL PRIMARY KEY,
  group_id BIGINT NOT NULL REFERENCES fed_group(id) ON DELETE CASCADE,
  status TEXT NOT NULL,
  dry_run BOOLEAN NOT NULL,
  message TEXT,
  started_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
  finished_at TIMESTAMP WITH TIME ZONE
);

CREATE INDEX IF NOT EXISTS fed_run_group_started_idx ON fed_run(group_id, started_at DESC);

-- Snapshot of this node's own album at the end of a run. Diffing the album against the
-- newest such baseline is how local changes are detected - a change detector for deriving
-- facts, not the convergence mechanism, which is the facts themselves.
CREATE TABLE IF NOT EXISTS fed_observation (
  id BIGSERIAL PRIMARY KEY,
  run_id BIGINT NOT NULL REFERENCES fed_run(id) ON DELETE CASCADE,
  group_id BIGINT NOT NULL REFERENCES fed_group(id) ON DELETE CASCADE,
  asset_id TEXT NOT NULL,
  checksum TEXT NOT NULL,
  is_trashed BOOLEAN NOT NULL,
  synced BOOLEAN NOT NULL,
  seen_at TIMESTAMP WITH TIME ZONE NOT NULL DEFAULT now(),
  CONSTRAINT fed_observation_unique UNIQUE (run_id, asset_id)
);

CREATE INDEX IF NOT EXISTS fed_observation_group_checksum_idx
  ON fed_observation(group_id, checksum);
