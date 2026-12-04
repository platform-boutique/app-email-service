# 3. The mailbox is in Postgres

Status: accepted (owner decision, platform plan of 2026-12-04). Replaces [ADR 1](0001-sqlite-mailbox.md).

## Context

ADR 1 kept the mails in a SQLite file. That is one file per replica: the service could only run once, needed a writable volume on Kubernetes, and the chart never had one. The target cluster runs three replicas in production and has a managed Postgres per environment, and real mail through AWS SES needs a record of what was sent that all replicas share.

## Decision

The mailbox is a Postgres database of its own (`DATABASE_URL`; TLS options are part of the URL, in the cluster `sslmode=verify-full`).

- Client: `psycopg` 3 with the binary wheel (musllinux, libpq included) and `psycopg-pool`, at most 5 connections per replica.
- The unique `event_id` makes storing idempotent across replicas (`ON CONFLICT DO NOTHING`).
- Forward-only migrations are run by the service at start, all pending ones in one transaction under an advisory lock; the applied versions are rows of `schema_migrations`. A database newer than the release is refused. No migration tool is added: the few statements live next to the code that uses them.
- Every operation is bounded (connect, pool wait and statement, on the server and on the client). SQLite's 10 s busy timeout is not carried over: the mailbox callers give a read 1 to 1.5 s.
- A database that is away at start is waited for; the pod is not ready until the mailbox is.
- Tests use an in-memory stand-in where the database is not the subject, and a real Postgres (opt-in) where it is; the same contract tests run against both.

Nothing is migrated from the SQLite files: they only ever existed in local demo stacks.

## Consequences

- Several replicas can run; no volume.
- Kafka on now needs a database; the Helm chart has to provide `DATABASE_URL` and the CA before this release consumes there.
- The tests of the database itself are not part of the shared pipeline's test job (it has no Postgres): they run with `PG_INTEGRATION=1`.
- Still no retention.
