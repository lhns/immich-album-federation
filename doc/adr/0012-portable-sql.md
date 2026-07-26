# 0012 — Postgres in production, H2 in tests, so only portable SQL

## Context
The merge logic is pure and easy to test with fakes, but the SQL around it (upserts,
retention deletes, migrations) is where subtle mistakes hide. Testing it required a real
database engine in the test suite without asking contributors to run one.

## Decision
Run Postgres in production and **H2 in PostgreSQL compatibility mode** in tests, executing
the real Flyway migrations and the real repository. That constrains the SQL to constructs
both engines support:
- `TIMESTAMP WITH TIME ZONE`, not `TIMESTAMPTZ`
- one `ALTER TABLE ... ADD COLUMN` per statement
- no `RETURNING` (insert, then select)
- `ON CONFLICT DO NOTHING` only; update-then-insert instead of `DO UPDATE`
- no partial indexes
- timestamps and cutoffs bound as parameters rather than computed with vendor syntax

## Consequences
- Every migration and query is exercised on every `sbt test`, which caught each of the
  incompatibilities above before they reached a deployment.
- Fat-jar packaging is *not* covered by these tests (the suite runs on the sbt classpath);
  a ServiceLoader merge bug once reached an image because of that.
- Single-writer assumptions substitute for constructs like advisory locks, which H2 lacks.

## Rejected alternatives
- **Postgres-only, tested via containers.** Heavier local setup and CI, for coverage of
  vendor features this schema does not need.
- **Mock the database.** Would not have caught a single one of the real SQL bugs.
