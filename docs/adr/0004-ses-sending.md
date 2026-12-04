# 4. Sending through SES: a sent record, one sender thread, never twice on its own

Status: accepted with the platform plan of 2026-12-04 (e-mail through AWS SES).

## Context

The platform can send real order confirmations through Amazon SES. Events are delivered at least once and several replicas consume them, SES has no idempotency key, and the demo must never mail a stranger.

## Decision

- Off unless `SES_SENDING_ENABLED=true`; only addresses listed in `SES_ALLOWED_RECIPIENTS`.
- The consumer does not call SES. It queues a row in `email_sends` in the transaction that stores the mail; its primary key is the `event_id`.
- A sender thread in each replica claims rows from Postgres. No separate worker deployment, no second topic.
- At most once per row: one SDK attempt, and an outcome that leaves open whether SES took the mail ends in `unknown` until a person decides.

## Alternatives not taken

- Calling SES from the consumer before the commit: an SES outage would stop the mailbox too, and a redelivery after a crash would send twice unless the same record existed anyway.
- Retrying ambiguous failures: no mail would go missing, some would arrive twice.
- An SQS queue or a Lambda: more infrastructure for the same open question at the SES call.

## Consequences

- Some failures need a person (see [Real sending](../sending.md)).
- The mailbox database is also the send queue; its loss or rollback affects what gets sent.
- Bounces and complaints are not consumed.
