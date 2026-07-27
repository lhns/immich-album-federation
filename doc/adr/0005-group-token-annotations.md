# 0005 — Albums are linked by a `[sync <token>]` annotation in their description

> **Partly superseded by [0018](0018-invite-pairing.md).**
> The shared token still links albums on one node. Across nodes it is a bearer secret, so
> federation uses one-time invites instead.


## Context
Linking albums across instances should be possible from the Immich UI, without editing
server-side configuration and without copying UUIDs around. An earlier design used mutual
annotations naming the peer and the partner album id (`[mirror <peer> <album-id>]` on both
sides), which was safe but tedious and did not generalize beyond two albums.

## Decision
An album joins a sync group by carrying `[sync <token>]` in its description. Every album
with the same token — on any number of instances — forms one group, and the tool derives
the pairwise links. Albums shared with the sync user that carry no annotation are
**stamped automatically** with a freshly generated random token, which is **appended** to
the existing description, never overwriting it. Linking is then: share both albums, copy
one album's token into the other.

Optional restrictions can be added to the annotation: `peers=<name,...>` and
`owners=<email,...>` limit who may join, `deletes=on|off` and `direction=push|pull|both`
tune the sync itself.

## Consequences
- The link lives with the album, so it travels with it and is visible to anyone who can see
  the album.
- Groups of three or more albums work naturally, including several albums on one instance.
- The token is a join credential: anyone who can read it (album viewers can) or guess it (a
  hand-typed name like `family`) could attach their own album. Generated tokens are
  unguessable, `peers=`/`owners=` restrict further, and rotating the token revokes a leak.
- Discovery must be conservative: a peer that could not be scanned never causes unlinking,
  and dry runs stamp nothing.

## Rejected alternatives
- **Mutual peer+album-id annotations.** Safe by construction but required copying UUIDs both
  ways and could not express n-way groups.
- **Album names as identity.** Not unique, and renaming an album would silently break or
  re-target a link.
