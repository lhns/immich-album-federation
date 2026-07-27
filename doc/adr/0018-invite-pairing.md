# 0018 — Pairing needs a one-time invite, and album access is a second consent

## Context
ADR 0005 links albums by a shared `[sync <token>]` annotation. Between one operator's own
instances that is fine: the token is a handle, and the only person who can write it into a
description is the operator. Once strangers are involved it is a bearer secret — knowing or
guessing the token is enough to join someone else's album.

A peer-to-peer system needs an admission decision that a specific human made, once, for a
specific counterpart.

## Decision
Two consents, kept separate, following the precedent of Syncthing's device-then-folder flow:

1. **Pairing** a node — a mutual, persistent decision to know each other.
2. **Admission** to a group — a per-album decision that needs its own fresh invite, even
   between nodes that are already paired.

An invite carries the inviter's node id, public key and current addresses, plus a **128-bit**
secret from a CSPRNG. It is single-use, expires (24 hours by default), and is stored only as a
hash. Redemption consumes the invite, pins the joining node's key and records membership in one
transaction.

The secret is 128 bits because NIST SP 800-63B permits shorter secrets only alongside rate
limiting and lockout, neither of which a peer-to-peer node can provide well. Making the secret
too large to guess is simpler and more robust than making guessing expensive.

Because it is single-use and short-lived, the invite can travel through the album description
itself (`[sync invite:<payload>]`), which is what lets two people complete a link without any
side channel. The annotation is rewritten to `[sync group:<uid>]` afterwards, so no secret
lingers where album viewers can read it.

The plain `[sync <token>]` form keeps its current meaning for albums on the *same* node, so
existing deployments are unaffected.

## Consequences
- Admitting someone to one album never exposes another: membership is checked per request.
- A leaked invite is bounded — one use, one group, 24 hours.
- Refusals are deliberately uninformative: unknown, spent and expired secrets are all
  `invalid_invite`, so an unpaired caller cannot probe which secrets were ever real.
- A refused redemption leaves no peering behind, and a wrong guess does not consume a valid
  invite. Both are tested.
- Identity is taken from the QUIC handshake, never the request body: a caller claiming another
  node's id, or presenting a key that does not hash to the id it claims, is refused.
- Keys are pinned on first use and never silently re-pinned. A mismatch fails loudly and
  requires deliberate unpairing.
- The operator has to move a string from one machine to another. That friction is the feature.

## How the annotation path executes
The description is the delivery channel, so discovery has to act on it, and discovery is
otherwise oblivious to federation. The split that keeps both true:

- `planDiscovery` stays pure and emits **intents** - the album, its description as scanned,
  and the directive - exactly as it already emits memberships and links for the pair path.
- `runAnnotationDiscovery` performs them through an **injected handler**, supplied as a thunk
  so a node is only brought up when an album actually asks for one.
- Previewing supplies a handler that holds no node, no store and no database, so a dry run
  *cannot* redeem. That matters more here than usual: redeeming spends a single-use invite on
  someone else's machine, which no preview may ever do.
- **State change first, rewrite second.** Rewriting first would destroy the only copy of a
  secret while leaving the album claiming a group it never joined; state-first leaves the
  secret in place for one more cycle and self-heals, because the next pass sees the invite
  alongside an existing group and rewrites without redeeming again.
- A failed action never strips its annotation. Silently consuming a credential that was never
  applied is far worse than a warning that repeats.

## The logging trade-off
A service with no terminal has to put the invite somewhere, so it is logged **once**, with a
one-time warning and a non-secret fingerprint for correlation. This is a real exposure: logs
get shipped and retained. It is accepted because the alternative — an invite the operator
cannot retrieve — makes the flow unusable for the service deployment, and because the secret is
single-use and expiring. Operators who care can mint invites from the CLI instead, where the
secret goes to their terminal only.

## Rejected alternatives
- **Keep the shared token.** Guessable, reusable, and grants access to whoever presents it.
- **A PAKE (SPAKE2, OPAQUE).** Would allow a short human-typed code safely. Real benefit, but
  a large amount of cryptographic machinery for a string that is pasted rather than typed.
- **QR codes / numeric comparison.** Good for phones, awkward for headless servers, which is
  the normal deployment here.
- **Manual key exchange with no invite.** Pairing then means editing config on both sides, and
  nothing scopes the peering to a particular album.
