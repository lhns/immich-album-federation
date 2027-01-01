# immich-album-federation

Two-way album mirroring between independent [Immich](https://immich.app) instances.

Immich itself has no federation (the maintainers consider it out of scope), so this tool
runs on the side: it periodically reconciles linked albums across servers over the
regular Immich HTTP API, tracking state in its own database. Photos are identified by
their content checksum (SHA-1, the same identity Immich uses for duplicate detection),
so the same photo uploaded independently on both sides never conflicts.

Targets Immich **v3.x**. Runs on JDK 21+ (Scala 3, direct style with
[Ox](https://github.com/softwaremill/ox), sttp-client4, Postgres via magnum/Flyway).

## Quick start (docker compose)

1. On each instance, create a sync user and API key (two minutes — see
   [Setting up a sync user](#setting-up-a-sync-user-once-per-instance)).
2. Create a `sync.yaml` with your instances and their sync users' API keys (see
   `doc/sync.example.yaml`; more instances are just more list entries):

   ```yaml
   peers:
     - name: alpha
       baseUrl: https://immich.example.org
       apiKey: <alpha sync user's api key>
     - name: beta
       baseUrl: https://immich.example.net
       apiKey: <beta sync user's api key>
   ```

3. Put this `docker-compose.yml` next to it (also in `doc/docker-compose.yml`) and
   `docker compose up -d` — everything instance-specific lives in `sync.yaml`:

   ```yaml
   services:
     db:
       image: postgres:17-alpine
       environment:
         POSTGRES_DB: immich_sync
         POSTGRES_USER: immich_sync
         POSTGRES_PASSWORD: immich_sync
       volumes:
         - db-data:/var/lib/postgresql/data
       healthcheck:
         test: ["CMD-SHELL", "pg_isready -U immich_sync"]
         interval: 5s
         timeout: 5s
         retries: 10
       restart: unless-stopped

     sync:
       image: ghcr.io/lhns/immich-album-federation:latest
       depends_on:
         db:
           condition: service_healthy
       environment:
         IMMICH_SYNC_DB_URL: jdbc:postgresql://db:5432/immich_sync
         IMMICH_SYNC_DB_USER: immich_sync
         IMMICH_SYNC_DB_PASSWORD: immich_sync
         IMMICH_SYNC_CONFIG: /config/sync.yaml
         # Reconcile continuously on this interval (30s / 15m / 1h).
         IMMICH_SYNC_INTERVAL: 15m
         # Preview mode: logs what would happen without writing anything.
         # Set to "false" once the plan looks right.
         DRY_RUN: "true"
         # Re-arm after a circuit-breaker quarantine: paste the one-shot rearm key
         # from the logs; it is consumed on use, so leaving it set is harmless.
         #IMMICH_SYNC_REARM: <rearm-key-from-logs>
       volumes:
         - ./sync.yaml:/config/sync.yaml:ro
       restart: unless-stopped

   volumes:
     db-data:
   ```

4. Share an album with the sync user on each instance, wait a cycle, and copy the
   generated `[sync <id>]` token from one album's description into the other's.

The compose file starts in **`DRY_RUN: "true"`** — the logs show exactly what would
happen without writing anything. When the plan looks right, set it to `"false"` and the
service reconciles continuously.

## The model: sync users

The tool never uses your personal account. On **each** instance you create a dedicated
user (e.g. `immich-sync`) and the tool logs in with that user's API key. An album
participates in syncing **only if you share it with the sync user** — the share is the
opt-in and the security boundary:

- The tool can only ever see albums you explicitly shared with it.
- Everything the tool uploads is owned by the sync user, so cleanup can never touch
  photos owned by real users.
- Revoking the share (or deleting the sync user) instantly cuts the tool off.

### Setting up a sync user (once per instance)

1. Admin panel → create user `immich-sync`. Give it a storage quota large enough for
   the content you expect to mirror (mirrored uploads land in its account; `0` =
   unlimited).
2. Log in as that user → Account Settings → API Keys → create a key with permissions:
   `album.read`, `album.update`, `albumAsset.create`, `albumAsset.delete`,
   `asset.read`, `asset.upload`, `asset.download`, `asset.delete`, `asset.update`,
   `server.about` (used for the startup version check; without it the check degrades
   to a logged warning).
3. Put the key into that peer's `apiKey` in `sync.yaml`.

### Registering instances

Peers are declared in one YAML file (see `doc/sync.example.yaml`), loaded via
`--config=path` or `IMMICH_SYNC_CONFIG`:

```yaml
peers:
  - name: alpha
    baseUrl: http://192.168.1.10:2283
    apiKey: <alpha sync user's api key>
  - name: beta
    baseUrl: https://immich.example.org
    apiKey: <beta sync user's api key>
```

Peers get stable database ids keyed by `name` — changing a `baseUrl` later is safe and
never orphans sync state. API keys live only in this file and in process memory; they
are never written to the database. The file is therefore the one secret to protect:
keep it out of version control and mount it read-only. This file is the only
instance-specific configuration; everything album-related happens in the Immich UI.

## Linking albums: `[sync <group>]`

1. Share an album with the instance's sync user (**editor** role).
2. On the next apply run, the tool automatically stamps the album's description with a
   fresh unique group id, e.g. `[sync mfrggzdfmztwq]`.
3. Do the same on the other instance's album — it gets its own id.
4. Copy one album's id into the other album's annotation (edit the description and
   overwrite the token). Albums carrying the **same** group id sync with each other.

That's the whole linking flow — no album UUIDs, no server-side config. It generalizes:
**any number of albums on any number of instances** carrying the same group id form an
n-way sync group (pairs sharing an album are automatically serialized, never synced
concurrently). You can also just type a name yourself (`[sync family]` on both) —
hand-picked names and generated ids are the same mechanism.

Note on same-instance groups (two albums on one server): Immich deduplicates content
per *user*, so mirrored photos become copies owned by the sync user — it works, but
budgets the sync user's quota accordingly.

Options inside the annotation (defaults: `deletes=on`, `direction=both`, no join
restrictions):

```
[sync family deletes=off direction=push peers=beta owners=alice@example.org]
```

- `deletes=on|off` — mirror album-membership removals. On by default; **either**
  member saying `off` disables propagation for that pairing.
- `direction=push|pull|both` — relative to the annotating album: `push` = my content
  flows out only, `pull` = I only receive.
- `peers=<name>,...` — only albums on the named instances may pair with this album.
- `owners=<email>,...` — only albums owned by these users may pair with this album
  (fails closed if a partner's owner cannot be determined).

### Who can join a group

The group token is a join credential: anyone who can read it (album viewers see
descriptions) or guess it can attach their own album — on any connected instance — and
sync with yours. Keep that in mind:

- Generated tokens are unguessable; hand-picked names like `family` are not. Use the
  generated ones for anything sensitive.
- For strict control, add `peers=` (which instances may join) and/or `owners=` (which
  users' albums may join) to your annotation. Both sides' restrictions must pass for a
  link to form; blocked joins are logged.
- A leaked token is revoked by rotating it: put a fresh generated token on all
  legitimate members; the pairs re-link additively.

Removing the annotation or unsharing the album unlinks it (the pair is disabled, all
history kept; a still-shared album simply gets a fresh unlinked id on the next run).
Re-linking later always restarts with a safe additive baseline.

## How syncing works

Each linked album pair is reconciled with a **baseline 3-way merge**:

1. The last successful apply run's observations are the *baseline* (the state both
   sides agreed on).
2. Each run fetches both albums and diffs each side against the baseline — per-side
   *adds* and *removals*, no clocks or timestamps involved.
3. Adds flow to the other side (bounded by direction).
4. Removals mirror only when `deletes` is active, and only removals detected in the
   same run — they never resurrect later.
5. Conflicts default to **add-wins**: a photo removed on one side but newly added on
   the other survives everywhere.

### What "deletion" means

Every image has **owners**: the instances where a real user contributed it. A copy this
tool synced somewhere is not owned there. The rule is:

> An image is removed from non-owners only once **every** owner has deleted it.

Concretely, when you delete a photo from a synced album:

| You deleted | What happens |
|---|---|
| a photo **you** contributed, and no one else did | it is removed from the other albums too (the synced copies) |
| a photo **someone else** contributed (you had a synced copy) | only your copy goes; it is **blocked** from syncing back to you, everyone else keeps it |
| a photo **both** of you contributed | nothing is removed anywhere — you withdrew your copy, and it flows back from the remaining owner. Delete it a second time to block it locally. |

The tool never removes a photo its owner still has, and never deletes native content —
only the copies it synced. Removal from an album is also not destruction: if the copy
was created by this tool (tracked per peer in `uploaded_asset`), is not favorited, not
archived, and is in no other album, it is additionally moved to the **trash**
(reversible). Every destructive action is recorded permanently in `deletion_log`.

**Unblocking.** A blocked image stays out until you say otherwise. Open the photo on an
instance that still has it, copy the asset id from the URL bar, and run
`--unblock=<assetId>` (or set `IMMICH_SYNC_UNBLOCK=<assetId>`, comma-separated for
several). It syncs back on the next cycle.

**Leaving a group never deletes anything.** If an album drops out (its annotation is
removed, its peer is paused or unreachable), the images it owned are *not* treated as
deleted: existing copies stay where they are, they simply stop spreading to new members.
Ownership is judged across the whole group, so a co-owned photo deleted by one owner also
never flickers in and out on the other members.

Deletion semantics are documented in more depth in
[ADR 0007](doc/adr/0007-ownership-aware-deletion.md).

### Cleaning up the sync user's library

Deleting or unlinking an album never destroys assets — the tool's uploaded copies stay
in the sync user's library as orphans. The opt-in cleanup pass reclaims them: set
`cleanupOrphans: true` on a peer in `sync.yaml` and each cycle trashes assets that pass
**every** guard:

- uploaded by this tool (`uploaded_asset` provenance) — user content is structurally
  out of scope;
- uploaded more than `IMMICH_SYNC_CLEANUP_AFTER_DAYS` ago (default 1 — deliberately
  short: cleanup should act while you're watching it, not surprise you weeks after
  enabling the flag);
- currently in **no** album (checked against a live scan of all visible albums and
  per-asset), not favorited, not archived, not already trashed;
- not the motion video of any album-resident live photo;
- the peer has no quarantined pair (frozen state stays frozen).

Trash only, never hard delete; every action is recorded in `deletion_log` as
`cleanup_trash`; `DRY_RUN=true` previews the pass. Extra net: if a still-wanted asset
is ever trashed, the next sync cycle finds its checksum in the trash and restores it
automatically. `IMMICH_SYNC_CLEANUP_MAX` caps a single pass (default 0 = unlimited,
oldest first).

### Safety rails

- **Preview mode on demand**: `DRY_RUN=true` (or `--dry-run`) logs every planned action
  without writing anything — to Immich or to album descriptions. The compose example
  starts with it enabled.
- **First run after linking is always an additive union** — an empty album linked to a
  full one gets filled, never the other way around.
- **API failures can never look like an empty album**: a failed fetch fails the run and
  records nothing.
- **Mass-removal circuit breaker**: losing more than the allowed number or fraction of
  a baseline in one run quarantines the pair — nothing is applied until it is re-armed.
  Thresholds resolve per side: pair override → per-server override (`maxRemovalCount`
  / `maxRemovalFraction` on the peer in `sync.yaml`) → global env defaults
  (`IMMICH_SYNC_MAX_REMOVALS` 25, `IMMICH_SYNC_MAX_REMOVAL_FRACTION` 0.3).
  When it trips, the log prints a one-shot **rearm key** (also listed again on every
  restart). Re-arming in docker: paste the key into `IMMICH_SYNC_REARM` (comma-separate
  several) and `docker compose up -d` — the key is consumed on use and a new trip
  issues a new key, so a leftover variable is harmless. Standalone: `--rearm=<pair-name>`
  (repeatable). A re-armed pair restarts with a safe additive baseline.
- **Server-level pause**: set `enabled: false` on a peer in `sync.yaml` — all its pairs
  are skipped (not unlinked) until you re-enable it.
- With `deletes=off`, removals are *suppressed*, not mirrored: the photo stays on the
  other side but is not copied back either (a tombstone remembers the removal until the
  photo is deliberately re-added).

## Federation: sharing with people who run their own Immich

Everything above assumes one operator holding every API key. Federation is the other shape:
**everyone runs their own node**, each holding credentials only for their own Immich, and the
nodes talk to each other directly.

Nobody can touch anybody else's library. Each node decides which albums it shares, who may
join them, and which local account the incoming photos belong to — so a friend's photos can
land in your **own timeline** instead of a sync user's.

The full design is in [doc/design/federation.md](doc/design/federation.md); the wire format
is specified in [doc/design/protocol-v1.md](doc/design/protocol-v1.md).

### How nodes find each other

A node's identity is an Ed25519 key pair, generated on first start and kept in its database.
The public half **is** the address: peers dial it by key over QUIC (iroh), with TLS 1.3 using
raw public keys. That means:

- no domain name, no certificate, no reverse proxy, no port forwarding;
- no certificate authority — you pin your peers' keys when you pair with them;
- it works on a LAN with no internet at all (see air-gapped below).

### Pairing walkthrough

Two consents: pairing two nodes is one decision, and letting a node into a specific album is
another. Every album link needs its own fresh invite, even between nodes that already know
each other.

**On your node**, mint an invite for the album you want to share:

```bash
docker compose run --rm immich-sync --invite=<your album id>
```

It prints a single-use invite, valid for 24 hours:

```
[federation] invite for album 7c1f... (group qk3n7vd2), single use, valid 24h:

  ybndrfg8ejkmcpqxot1uwisza345h769ybndrfg8...

[federation] give this to one person only.
```

Give that string to **one person**, however you like — chat, voice, paper. It is single-use
and expires, so a channel that is merely inconvenient to eavesdrop on is fine.

**On their node**, they paste it into the description of the album they want to share — in
Immich itself, no shell needed:

```
Our holiday photos
[sync invite:ybndrfg8ejkmcpqxot1uwisza345h769ybndrfg8...]
```

On the next cycle their node joins the group and rewrites the description, so the secret does
not linger where album viewers can read it:

```
Our holiday photos
[sync group:qk3n7vd2]
```

Both albums now belong to the same group and start converging. If they would rather use a
shell, `--join=<invite> --album=<album id>` does the same thing.

### Running a node

```bash
docker compose run --rm immich-sync --serve   # with IMMICH_SYNC_INTERVAL set, this is the service
```

| Command | What it does |
|---|---|
| `--serve` | Serve peers and reconcile groups every cycle |
| `--invite=<albumId>` | Mint a single-use invite for that album's group, creating it if needed |
| `--join=<invite> --album=<albumId>` | Redeem someone's invite, joining with your album (or paste it into the album description instead) |
| `--unblock=<assetId>` | Lift a block, so the photo is fetched from an owner again |
| `--rearm=<pairName\|groupUid>` | Clear a quarantine after a circuit-breaker trip |
| `--peers` | List paired peers, their state and known addresses |
| `--unpair=<nodeId>` | Stop exchanging with a peer. **Deletes nothing** |
| `--instance=<name>` | Which of your Immich instances to use, if you configured more than one |

| Variable | Default | Meaning |
|---|---|---|
| `IMMICH_FED_RELAYS` | `disabled` | `disabled` = direct connections only. `default` = use n0's relays for hole punching |
| `IMMICH_FED_BIND` | `0.0.0.0:0` | Local bind address. Pinning a port improves hole punching |

Both can live in the config file instead, next to the rest of the topology:

```yaml
node:
  relays: disabled     # or: default
  bindPort: 0
```

The environment variables override the file, for one-off runs.

### Annotations that drive federation

Alongside the `[sync <group>]` token used for pairs, three directives are recognised in an
album description:

| Directive | What it does |
|---|---|
| `[sync invite:<invite>]` | Join the group this invite names, then rewrite itself to the group marker |
| `[sync group:<uid>]` | Marks the album as federating in that group. Left in place |
| `[sync rearm:<key>]` | Clear a quarantine using the one-shot key from the log, then remove itself |

A directive that cannot be understood is reported and otherwise ignored — importantly, it does
not cause the album to be treated as unannotated. An action that fails leaves its annotation
alone so you can retry or delete it.

A node only starts a QUIC endpoint if you use a federation command or already have groups, so
a pure pair-sync installation is unaffected.

### Air-gapped and LAN-only

With `IMMICH_FED_RELAYS=disabled` (the default) a node contacts no outside infrastructure at
all: no relays, no discovery service, no DNS. It dials peers directly at the addresses the
invite carried, and peers refresh each other's addresses over connections they already have.

Two machines on an isolated LAN can pair and sync with nothing else on the network. This is
tested on every run, not just claimed: `TransportSuite` stands up two endpoints on loopback
with relays off and moves a blob between them.

If your peers are on different home networks, set `IMMICH_FED_RELAYS=default` so iroh can hole
punch. Relays see that two node ids exchanged bytes; they never see your photos.

### What a delete means here

Exactly what it means for pairs ([ADR 0007](doc/adr/0007-ownership-aware-deletion.md)),
because the rules are re-derived from the same matrix:

- **You delete a photo you contributed** — it goes away for everyone, once no other
  contributor still has it.
- **You delete a photo someone else contributed** — it goes away *for you only*, and never
  comes back. Their copy is untouched. Add the photo yourself again to undo it.
- **A photo two people contributed, one deletes it** — nothing happens anywhere; the other
  contributor still owns it.

All the usual rails apply per group: the first run only adds, a sudden cliff of removals
quarantines the group with a one-shot rearm key, deletions go to Immich's trash rather than
being erased, and every destructive action is written to a permanent log.

### Security notes, briefly

- Invites are 128-bit, single-use, expiring, and stored only as a hash.
- Being paired does not grant access to your other albums: membership is checked per request.
- Peers cannot claim an identity they do not hold — identity comes from the QUIC handshake.
- Fetched photos are checksum-verified before import, so a peer cannot substitute content.
- `--unpair` stops exchange and deletes nothing, on either side.

## Running without docker

Requirements: JDK 21+, [sbt](https://www.scala-sbt.org), Postgres.

```sh
sbt test                                        # full suite (in-memory + H2 integration)
sbt "run --config=./sync.yaml"                  # one full reconciliation
sbt "run --config=./sync.yaml --dry-run"        # preview only, writes nothing
sbt "run --discover"                            # annotation discovery only
sbt "run --rearm=<pair-name>"                   # clear quarantine, re-baseline additively
sbt "run --unblock=<asset-id>"                  # let a blocked image sync again
sbt "run --pair=<pair-name>"                    # sync a single pair
sbt assembly                                    # build a runnable fat jar
```

Without `IMMICH_SYNC_INTERVAL` the tool runs one reconciliation and exits (cron-style);
with it (e.g. `15m`) it loops as a long-running service. Run exactly one instance of
the tool per database (single writer); within a run, cycles never overlap and pairs
sharing an album are serialized. The config file is read once
at startup, so changes to `sync.yaml` (new peers, `enabled: false`, thresholds) take
effect on the next restart. Environment variables are documented in
`doc/sync.local.env.example`. Migrations run automatically (Flyway, bundled in the jar).

Originals, including federation blobs on both the serving and the receiving side, are
spooled through a temp file (`java.io.tmpdir`), never held in memory, so free disk must
cover the concurrent transfers' largest assets. The process exits on an `OutOfMemoryError`
(the image passes `-XX:+ExitOnOutOfMemoryError`) and when nothing has progressed for
`IMMICH_SYNC_STALL_TIMEOUT` (default `30m`), so run it under a restart policy
([ADR 0020](doc/adr/0020-bounded-memory-fail-fast.md)).

## State, audit, and retention

| table | purpose | lifecycle |
|---|---|---|
| `sync_peer` | registered instances (stable ids, mutable base URLs) | permanent |
| `sync_group` / `sync_album` | group tokens (surrogate-keyed) and per-album membership | permanent, one row per album |
| `album_pair` | derived sync pairs, mode/deletes config, quarantine state | permanent (disabled, never deleted) |
| `sync_run` / `sync_event` | one row per reconciliation + event ledger | pruned after `IMMICH_SYNC_AUDIT_RETENTION_DAYS` (default 90, `0`=keep) |
| `asset_observation` | per-run album snapshots (the baseline) | newest `IMMICH_SYNC_OBSERVATION_KEEP_RUNS` runs (default 5); the baseline run is never pruned |
| `tombstone` | removal lifecycle (active = suppressing; resolved = audit) | active rows never deleted; resolved rows pruned with audit retention |
| `uploaded_asset` | provenance of every asset the tool created | **never deleted** (drives ownership and trash-eligibility) |
| `deletion_log` | permanent record of every album removal / trash the tool performed | **never deleted** |

Design decisions and their rationale live in [`doc/adr/`](doc/adr/).
