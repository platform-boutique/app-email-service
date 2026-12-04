# Operations

## Health

`grpc.health.v1.Health/Check` on the gRPC port (`8080`) answers `NOT_SERVING` until the mailbox database is connected and migrated (at once without `DATABASE_URL`), then `SERVING` for good. After that it deliberately looks at neither the database nor Kafka, so an outage does not remove the pods, and it stays `SERVING` during the short shutdown drain. The image `HEALTHCHECK` (exec form, no shell) uses `grpc.channel_ready_future` against `localhost:$PORT`.

```bash
grpcurl -plaintext localhost:8080 grpc.health.v1.Health/Check
grpcurl -plaintext localhost:8080 list
```

## Shutdown

`SIGTERM` and `SIGINT` are handled, also as PID 1. The Kafka consumer (if on) finishes and commits its current message and closes (bounded at 2 s, in parallel with the drain; a stuck consumer thread is abandoned and its message is redelivered). The server stops accepting RPCs and gives in-flight ones up to 2 s (`server.stop(2)`). Telemetry is flushed, bounded at 2 s, also when the collector is unreachable, and the process exits 0. The worst case is 4 s, which fits a termination grace period of 5 s. `docker stop` of this image with the OTLP and Pyroscope addresses pointed at an address that never answers took 2.0 s and the exit code was 0 (2026-11-22, Kafka off). `telemetry.shutdown()` waits for its flush for exactly its deadline: measured 2.00-2.01 s against an unreachable collector; an earlier note of 5-6 s did not reproduce.

## Scaling and replicas

The service keeps no state of its own: the mailbox is in Postgres ([ADR 3](adr/0003-postgres-mailbox.md)). Replicas share the consumer group, so the topic's partitions are split between them, and every replica reads the whole mailbox. Each replica holds at most 5 database connections (1 when idle). Replicas that start together run the migrations one after the other under a Postgres advisory lock. The mailbox has no retention or pruning and grows with every order.

## Database time limits

| What | Bound |
|---|---|
| Connecting | `connect_timeout` 5 s, unless `DATABASE_URL` says otherwise |
| A mailbox read (RPC) | 0.9 s for waiting for a connection and running the query, less when the RPC has less time left |
| Storing a mail (consumer) | 5 s, then retried |
| Migrations at start | 30 s per attempt, including the wait for another replica; retried |
| Enforcement | `statement_timeout` on the server; if the server or network goes silent, the client shuts the socket down 0.25 s after the bound |

## Failure behaviour

| Failure | Behaviour |
|---|---|
| Kafka down, unreachable or topic missing | the client reconnects on its own; gRPC and health are unaffected; the topic is picked up at the next metadata refresh (30 s) |
| Database unreachable at start | waited for with backoff 1 s to 10 s, `error` log per attempt, health `NOT_SERVING`, the consumer is not started; unusable `DATABASE_URL`, missing URL with Kafka on, or a schema newer than the release: exit 1 |
| Database restart or failover | connections that no longer answer are replaced on the next use; operations fail (and are retried or answered `UNAVAILABLE`) until the database is back |
| Database error while storing | retried in place with backoff 1 s to 30 s, never skipped, nothing committed until stored |
| Commit fails | retried with backoff; after a rebalance the record is redelivered and ignored as a duplicate |
| Malformed event, wrong `schema_version`, other `event_type`, missing fields | warning log with topic, partition, offset and the reason (never the payload), record skipped and committed |
| Event that cannot be rendered | error log with order id and offset, skipped (retrying cannot help) |
| SES unreachable, slow or refusing (sending on) | the mail is stored and the offset committed regardless; refused sends are retried, unclear ones become `unknown` (see [Real sending](sending.md)) |
| `ListOrderEmails` with more than 50 distinct ids | `INVALID_ARGUMENT` |
| Unknown mail, or a mail of another order | `NOT_FOUND` (`email not found`) |
| Database error in a mailbox RPC | `UNAVAILABLE` |
| Collector unreachable | the exporters' retry errors are JSON lines on stdout (an identical one once a minute) and the service keeps serving |

## Runbook

| Symptom | Check |
|---|---|
| No mails in the frontend's `/emails` | is `KAFKA_BROKERS` set? With Kafka off nothing is stored. Is the pod ready (mailbox log line "mailbox ready")? Then the consumer logs and the order id of the event |
| Mails missing for some orders | checkout logs `EVENT NOT PUBLISHED order=<id>` when the publish failed; nothing re-publishes it |
| Same event twice | by design one mail: the unique `event_id` ignores the duplicate (`duplicate event` info log) |
| A confirmation did not arrive (sending on) | `email_sends` for the order (queries in [Real sending](sending.md)); no row means the recipient was not allowed or sending was off when the event was stored |
| Mailbox table grows | there is no retention; delete rows of `emails` by hand |
| Process exits at start | the log line says why: `DATABASE_URL` missing or unusable, or the database schema is newer than this release supports |

There is no dashboard or alert rule for this service in the repository yet (the dashboards are an open task).
