# 0017 — iroh QUIC is the only transport; dial by key, no PKI, no ports

## Context
Peer-to-peer nodes have to reach each other across home networks. The conventional answer —
each node exposes an HTTPS endpoint — asks every participant to obtain a domain name, run a
reverse proxy, get a certificate, renew it, and forward a port. That is an adoption cliff for
a tool whose whole point is that a friend can join.

The trust model we want is also not the web's. We do not want a certificate authority
vouching for names; we want to dial a specific key and refuse anything else.

## Decision
iroh 1.x is the sole transport, via its first-party Kotlin/JVM binding on Maven Central
(`computer.iroh:iroh`, JNA fat jar with prebuilt natives, JDK 21+, MIT/Apache-2.0).

It matches the trust model at the transport layer: an endpoint id **is** an Ed25519 public
key, TLS 1.3 uses raw public keys (RFC 7250) with mutual authentication, and both sides learn
the other's authenticated key from the handshake. Authorization is then an allowlist check
rather than a signature scheme of our own. Hole punching with relay fallback means no node
needs a public address, a forwarded port, a DNS name or a certificate.

**Air-gapped operation is a first-class configuration, not a fallback.** With relays and
discovery disabled, a node dials a peer's direct address over plain UDP and contacts no n0
infrastructure at all. That configuration was the gate for this whole design and is exercised
by `TransportSuite` on every test run.

## Consequences
Simplifications, all of them things we do not have to build: no request-signing scheme, no
nonce-replay table, no public URL configuration, no reverse-proxy or TLS documentation, and no
HTTP server or client dependency. The wire format is framed JSON over QUIC bi-streams with an
ALPN that doubles as the protocol version.

Costs, recorded honestly:
- The binding exposes only the QUIC layer (`iroh-blobs` is pre-1.0 and not in the FFI), so
  photos travel as framed bytes verified by checksum — which is what we already do.
- Every binding method is a Kotlin `suspend` function and must be driven by kotlinx
  `runBlocking`; a hand-rolled `Continuation` accepts the first poll and then stalls forever,
  which looks exactly like a broken native library. See `Suspend.java`.
- A bare `EndpointBuilder` has no rustls crypto provider — the preset installs it. Skipping
  the preset fails at bind with "Missing or incompatible rustls crypto provider configured".
- Kotlin mangles methods taking `UInt` into names like `readToEnd-qim9Vi0`, which no JVM
  language can spell; they are reached reflectively.
- Natives are glibc only, so no musl/Alpine images. Our Temurin base is glibc, so this is
  accepted rather than solved.
- We are early users of this binding on a server JVM.
- With relays enabled, n0's relays see connection metadata (never payloads). The config
  exposes `disabled` and `default` so the trade-off is the operator's to make.

## The spike that gated this
Before any federation code was written, one test had to prove two endpoints could talk with
**no relay and no DNS discovery**, dialing by key at an explicit loopback address. Green meant
proceed; red meant iroh could not serve air-gapped setups and HTTPS with Ed25519-signed
requests came back as the primary.

It went green, but only after three false failures that were all ours: a missing preset (read
as a broken artifact), a hand-rolled coroutine bridge that stalled (read as a hung native), and
a mangled method name. The published artifact was correct throughout. The episode is recorded
here because the failure signatures were extremely misleading, and someone debugging this
binding again deserves the shortcut.

## Rejected alternatives
- **HTTPS with Ed25519-signed requests.** The fallback the plan named. Works, but asks every
  participant for a public endpoint and a certificate, and adds replay protection we would
  have to get right ourselves.
- **Mutual TLS with self-signed certificates pinned by key.** The same trust model, and it
  loses NAT traversal while adding X.509 generation (JDK 21 exposes no public API for it, so
  BouncyCastle would be required).
- **Bearer tokens over HTTPS.** A stolen token is a stolen identity; keys are not transferable
  by copying a config file.
- **Building our own iroh natives.** Considered when the artifact appeared broken. Would have
  meant a Rust toolchain and a cross-compilation matrix in CI, for a defect that turned out not
  to exist.
