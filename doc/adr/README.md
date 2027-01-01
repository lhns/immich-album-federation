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
| [0014](0014-bounded-memory-fail-fast.md) | Transfers spool through disk; the process dies rather than hangs |
