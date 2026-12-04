# Architecture

## Context

```mermaid
flowchart LR
    checkout[checkout-service] -- "SendOrderConfirmation (only while Kafka is off) :8080" --> email[email-service]
    frontend[frontend] -- "ListOrderEmails, GetOrderEmail" --> email
    checkout -. "publishes orders.placed" .-> kafka[(Kafka)]
    kafka -. "consumes orders.placed (KAFKA_BROKERS)" .-> email
    email --> db[(Postgres mailbox, DATABASE_URL)]
    email -. "SendEmail, only with SES sending on" .-> ses[Amazon SES]
    email -. "OTLP gRPC, optional" .-> otel[OTLP collector]
    email -. "push, optional" .-> pyro[Pyroscope]
```

email-service renders the order-confirmation template and, on the Kafka path, stores the mail in its Postgres database that the frontend reads through `MailboxService` on the same port. It calls no other service of the platform; with [real sending](sending.md) switched on (off by default) a sender thread also hands queued mails to Amazon SES. The callers are taken from the README ("Called by"); `checkout-service` publishing the event and calling `SendOrderConfirmation` was checked in its `origin/main` code on 2026-11-21, the frontend's use of the mailbox RPCs too (`ListOrderEmails`, `GetOrderEmail` in `cmd/server/mailbox.go`).

## The two paths

| | Direct path | Kafka path |
|---|---|---|
| Switch | always there | `KAFKA_BROKERS` set |
| Trigger | `EmailService/SendOrderConfirmation` from checkout, which calls it only while Kafka is off | `orders.placed` event |
| What happens | the template is rendered to prove the order data is valid, the request is logged | rendered (HTML and plain text), stored in the mailbox, logged, offset committed |
| Mailbox | nothing written | one row per `event_id` |

```mermaid
sequenceDiagram
    participant CO as checkout-service
    participant K as Kafka
    participant EM as email-service (consumer)
    participant DB as Postgres mailbox
    participant FE as frontend
    CO->>K: orders.placed (key = order id)
    K-->>EM: record
    EM->>EM: parse, check schema_version 1
    EM->>DB: INSERT ... ON CONFLICT DO NOTHING (unique event_id)
    EM->>K: commit offset (after the store)
    FE->>EM: ListOrderEmails(order ids the visitor owns)
    EM-->>FE: mails without bodies, newest first
    FE->>EM: GetOrderEmail(email id, order id)
    EM-->>FE: one mail with bodies
```

## Components

| File | Role |
|---|---|
| `src/server.py` | gRPC server (10-thread pool) with `EmailService`, `MailboxService` and `Health` on one port, reflection, SIGTERM handling |
| `src/consumer.py` | the `orders.placed` consumer (`kafka-python`): parse and skip rules, retries, manual commit |
| `src/rendering.py`, `templates/` | Jinja2 rendering shared by both paths (HTML and plain-text twin) |
| `src/mailbox_store.py`, `src/mailbox_service.py` | the Postgres mailbox (`psycopg` 3 pool, versioned migrations, bounded operations) and the `MailboxService` servicer |
| `src/telemetry.py`, `logsetup.py`, `kafka_trace.py`, `runtime_metrics.py` | telemetry contract, JSON logs, trace context from Kafka headers, Python runtime metrics |
| `proto/` | `email.proto`, `mailbox.proto`, `health.proto`; the stubs are generated in the Docker build, not committed |

## Decisions

[ADR 2](adr/0002-commit-after-store-idempotent-by-event-id.md), [ADR 3](adr/0003-postgres-mailbox.md) (replaces [ADR 1](adr/0001-sqlite-mailbox.md)).
