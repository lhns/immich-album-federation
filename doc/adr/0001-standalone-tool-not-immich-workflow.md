# 0001 — A standalone service, not an Immich workflow or plugin

## Context
Immich v3 introduced workflows built on a WebAssembly plugin system (trigger → filter →
action), which raised the question whether album federation could live inside Immich
itself rather than beside it.

## Decision
Build a standalone service that talks to each instance over the regular HTTP API.

## Consequences
- Full control over scheduling, reconciliation state, and byte transfer between servers.
- Requires its own database and deployment, and its own API keys per instance.
- Immich's workflow webhook action can still be used later as a low-latency trigger; the
  periodic reconciliation stays the source of truth.

## Rejected alternatives
- **An Immich workflow or Wasm plugin.** Workflow triggers are intra-instance asset events
  and their actions operate on the local library; a plugin runs sandboxed, one event at a
  time, with an outbound-HTTP host function. There is no way to pull from another instance,
  stream originals, or run the periodic n-way reconciliation a merge needs. Immich
  maintainers also consider federation out of scope for core, so the integration surface
  cannot be expected to grow in that direction.
