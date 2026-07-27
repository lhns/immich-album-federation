# immich-album-federation protocol, version 1

A normative description of what goes over the wire, sufficient to write an independent
implementation. The rationale lives in [federation.md](federation.md); this document is
deliberately terse.

Key words follow RFC 2119.

## 1. Transport

Implementations MUST use QUIC as provided by iroh 1.x, with ALPN:

```
immich-album-federation/1
```

The ALPN carries the protocol version. An incompatible version MUST fail to connect rather
than fail to parse, so version negotiation is the handshake's job and not the protocol's.

Endpoint identity is an Ed25519 public key (iroh `EndpointId`). TLS 1.3 with raw public
keys (RFC 7250) authenticates both directions. An implementation MUST take the peer's
identity from the handshake and MUST NOT trust any identity asserted in a message body.

A node MAY disable relays and discovery entirely, in which case it is reachable only at
addresses a peer already knows. Implementations MUST NOT require relay availability.

## 2. Framing

One request per bidirectional stream:

```
client -> server   request frame, then the send side is finished
server -> client   response frame
                   for a blob response only, exactly `length` raw bytes follow
```

A frame is:

```
+--------+--------+--------+--------+ ------------------------ +
| length (uint32, big-endian)       | payload (UTF-8 JSON)     |
+--------+--------+--------+--------+ ------------------------ +
```

- `length` counts the payload only.
- `length` MUST be greater than 0 and MUST NOT exceed **1048576** (1 MiB). A receiver MUST
  reject an oversized length **before** allocating for it.
- A short read of either the header or the payload is a truncated frame and MUST be an
  error, not an empty message.

The payload is an envelope:

```json
{ "op": "<operation>", "body": { ... } }
```

A frame missing `op` or `body`, or whose JSON is malformed, MUST be rejected with
`bad_request`.

## 3. Operations

### 3.1 hello

Identifies the caller and refreshes both sides' knowledge of each other's addresses.

Request `op = "hello"`:

```json
{ "protocol": 1, "nodeId": "<64 hex chars>", "addresses": ["10.0.0.5:41234"] }
```

Response `op = "hello"`:

```json
{ "protocol": 1, "nodeId": "<64 hex chars>", "addresses": ["10.0.0.6:51820"] }
```

A responder MUST reject a mismatched `protocol` with `bad_request`. A responder SHOULD
record the caller's addresses only if the caller is an already-paired peer.

### 3.2 pair

Redeems a one-time invite. This is the ONLY operation an implementation may accept from an
unknown peer.

Request `op = "pair"`:

```json
{
  "secret": "<base32 invite secret>",
  "nodeId": "<64 hex chars>",
  "publicKey": "<base64 of 32 bytes>",
  "addresses": ["10.0.0.5:41234"]
}
```

Response `op = "pair"`:

```json
{ "nodeId": "<responder's id>", "groupUid": "<group uid>" }
```

A responder MUST verify, in this order:

1. `nodeId` equals the handshake-authenticated identity, else `unauthorized`;
2. `publicKey` decodes and its lowercase hex equals that identity, else `unauthorized`;
3. the invite is known, unconsumed and unexpired, else `invalid_invite`.

Consuming the invite, pinning the caller's key and recording group membership MUST be
atomic. A failed redemption MUST leave no peering behind and MUST NOT consume a valid
invite.

Responders MUST NOT distinguish unknown, spent and expired secrets in the error returned.

### 3.3 facts

A delta pull over the responder's own facts for one group.

Request `op = "facts"`:

```json
{ "groupUid": "<group uid>", "since": 0 }
```

Response `op = "facts"`:

```json
{
  "seq": 42,
  "complete": true,
  "facts": [
    { "checksum": "<base64 SHA-1>", "owned": true, "present": true, "blocked": false, "seq": 42 }
  ]
}
```

- Facts MUST be those of the responding node only, with `seq > since`, ordered by `seq`
  ascending.
- `seq` in the response is the responder's current high-water mark for the group.
- `complete` is false when the page was truncated; the caller then repeats from the highest
  `seq` it received. Implementations SHOULD page at 2000 facts.
- `since = 0` MUST return the responder's full state. A full pull and an incremental pull
  MUST converge to the same result.
- A sequence number MUST increase when a fact changes and MUST NOT change when it does not.

Fact semantics:

| Field | Meaning |
|---|---|
| `owned` | a native copy exists on the responding node |
| `present` | the photo is currently in the responding node's album |
| `blocked` | the responding node deleted a copy it did not contribute |

### 3.4 blob

Fetches the bytes of one photo.

Request `op = "blob"`:

```json
{ "groupUid": "<group uid>", "checksum": "<base64 SHA-1>" }
```

Response `op = "blob"`, followed immediately by `length` raw bytes on the same stream:

```json
{
  "filename": "beach.jpg",
  "fileCreatedAt": "2026-01-01T00:00:00.000Z",
  "fileModifiedAt": "2026-01-02T00:00:00.000Z",
  "length": 482912
}
```

- A responder MUST serve only photos currently in that group's album. Membership of the
  group does not grant access to the library behind it.
- `length` MUST NOT exceed 8 GiB. A caller MUST reject a larger announcement.
- A caller MUST verify that the received bytes hash to the requested checksum, and MUST
  discard them otherwise. Authentication establishes who the peer is; it does not
  establish that it sent what it promised.

## 4. Errors

Any request MAY be answered with `op = "error"`:

```json
{ "code": "unauthorized", "message": "not a member of that group" }
```

| Code | Meaning |
|---|---|
| `bad_request` | Malformed frame, body, or protocol mismatch |
| `unauthorized` | Not a paired peer, or not a member of the group |
| `unknown_group` | Reserved; implementations SHOULD answer `unauthorized` instead |
| `invalid_invite` | Invite unknown, expired or already consumed |
| `not_found` | Group member, but the requested blob is not held |
| `internal` | The responder failed; details stay in its log |

`message` is for humans. Implementations MUST NOT put private data (album names, paths,
user identifiers) in it, and callers MUST NOT parse it.

A responder MUST answer `unauthorized` rather than `unknown_group` for a group it does not
have, so a non-member cannot probe which group uids are real.

## 5. Authorization summary

| Operation | Requires |
|---|---|
| `pair` | a valid invite |
| `hello` | nothing (but addresses are recorded only for known peers) |
| `facts` | a paired, enabled peer that is a member of the named group |
| `blob` | the same, plus the photo being in that group's album |

## 6. Invite format

An invite is base32 (RFC 4648 alphabet, lowercase, no padding) of this JSON:

```json
{
  "v": 1,
  "n": "<inviter node id, 64 hex chars>",
  "k": "<inviter public key, base64 of 32 bytes>",
  "a": ["10.0.0.5:41234"],
  "s": "<secret, base32 of 16 random bytes>"
}
```

- The secret MUST be at least 128 bits from a cryptographically secure source.
- It MUST be single-use and MUST expire; 24 hours is the default.
- A responder MUST store only a hash of the secret.
- A redeemer MUST check that the node that answers is the node the invite named.

## 7. Checksums

The identity of a photo is `base64(SHA-1(bytes))`, matching Immich's own asset checksum, so
that a photo already present is recognised without re-uploading it. SHA-1 is used for
compatibility with Immich, not for security: it establishes that bytes are the *same* photo
Immich would deduplicate, and a peer that is not trusted with content should not be in the
group at all.
