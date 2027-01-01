# Architecture decision records

Short records of the decisions that shape this tool, so the reasoning survives the code.
Each one states the context, the decision, its consequences, and what was rejected.

| # | Decision |
|---|---|
| [0001](0001-standalone-tool-not-immich-workflow.md) | A standalone service, not an Immich workflow or plugin |
| [0002](0002-baseline-merge-not-event-log.md) | Baseline 3-way merge instead of an event log with latest-wins |
| [0003](0003-checksum-as-identity.md) | Content checksum as the cross-instance identity of an image |
| [0004](0004-sync-user-only.md) | The tool acts only as a dedicated sync user; sharing is the opt-in |
| [0005](0005-group-token-annotations.md) | Albums are linked by a `[sync <token>]` annotation in their description |
| [0006](0006-deletion-is-album-removal-plus-trash.md) | Deletion means album removal plus provenance-gated trash, never a hard delete |
| [0007](0007-ownership-aware-deletion.md) | An image leaves non-owners only when every owner has deleted it |
| [0008](0008-dry-run-facades.md) | Dry run is a read-only facade, not scattered flag checks |
| [0009](0009-safety-rails.md) | Additive first run, circuit breaker, quarantine, one-shot rearm keys |
| [0010](0010-data-lifecycle.md) | Separate state and audit retention, with a never-deleted set |
| [0011](0011-single-config-file.md) | One config file carries the topology and the API keys |
| [0012](0012-portable-sql.md) | Postgres in production, H2 in tests, so only portable SQL |
| [0013](0013-single-writer.md) | One writer per database; pairs sharing an album are serialized |
| [0014](0014-peer-to-peer-nodes.md) | Every participant runs a node; nobody holds anyone else's keys |
| [0015](0015-delta-pull-of-facts.md) | Nodes exchange CRDT facts by delta pull, not activity messages |
| [0016](0016-single-writer-facts.md) | One writer per key: facts are a single-writer CRDT |
| [0017](0017-iroh-as-the-only-transport.md) | iroh QUIC is the only transport; dial by key, no PKI, no ports |
| [0018](0018-invite-pairing.md) | Pairing needs a one-time invite, and album access is a second consent |
| [0019](0019-own-timeline-mode.md) | Synced photos may land in the user's own timeline |
| [0020](0020-bounded-memory-fail-fast.md) | Transfers spool through disk; the process dies rather than hangs |

## Design documents

Longer than an ADR, for things that need a shape rather than a decision.

| Document | Contents |
|---|---|
| [federation.md](../design/federation.md) | Threat model, pairing, the fact model and its merge table, a cycle, failure behaviour, deployment shapes |
| [protocol-v1.md](../design/protocol-v1.md) | Normative wire specification: framing, operations, errors, invite format |
