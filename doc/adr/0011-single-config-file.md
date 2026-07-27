# 0011 — One config file carries the topology and the API keys

> **Partly superseded by [0014](0014-peer-to-peer-nodes.md).**
> One config holding several participants' API keys is the centralized model federation
> replaces. A node's config carries only its own credentials.


## Context
Configuration started split across three places: peers in the database, API keys in one
environment variable per peer, and a host allow/block list plus private-network guard for
peer URLs. Adding an instance meant touching all of them, and the example naturally read as
a two-instance "source → target" setup.

## Decision
A single YAML file declares the peers (name, base URL, API key, optional per-peer
thresholds and flags) and optional manual pairs. It is upserted into the database at
startup; the database keeps runtime state only. API keys live in the file and in process
memory — never in the database. The host allowlist was removed.

## Consequences
- Adding an instance is one list entry; peers are equal participants, with no direction
  implied by the configuration shape.
- The config file is the one secret to protect (gitignored, mounted read-only). Docker
  deployments need no per-peer environment plumbing.
- Peers are keyed by name (case-insensitively), so changing a base URL updates the existing
  peer and keeps its stable id — sync state never orphans when a hostname changes.

## Rejected alternatives
- **`apiKeyEnv` indirection** (config names an env var per peer). Keeps keys out of the
  file, but every deployment then needs both a file and a matching set of env vars, scaling
  with the number of peers.
- **Host allow/block lists.** They guarded URLs that come exclusively from the
  operator-controlled config; anyone who can edit it already holds the API keys, so the
  check protected nothing while making legitimate setups fail.
