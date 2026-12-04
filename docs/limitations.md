# Known limitations

- Real mail only with SES sending on (off by default), only from the Kafka path and only to allowlisted addresses; a confirmation can be missing after some failures (see [Real sending](sending.md)). Bounces and complaints are not processed. Not tried against AWS.
- The template has no logo or web font (no external resources: the mail is shown in a sandboxed iframe); the legacy gRPC path renders ids and a computed total because that request carries no names or total.
- Neither path logs the recipient address (the gRPC path used to; it logs `order=<id>` now).
- No retention or pruning: the mailbox grows with every order.
- Forward-only migrations: a release older than the database schema refuses to start, so rolling back past a schema change needs the schema rolled back by hand.
- While `DATABASE_URL` points at an unreachable database at start, the pod is not ready (health `NOT_SERVING`) and the direct `SendOrderConfirmation` path, which needs no database, is only reachable by clients that ignore health.
- The mailbox stores recipients and bodies in clear text in the database; access control is the caller's job (`ListOrderEmails` trusts the order ids it is given).
- Delivery from Kafka is at-least-once: after a crash between the store and the commit the event is read again and ignored by the unique `event_id`. A mail's `created_at` is the time it was stored, not the event's `occurred_at`.
- A record whose fields have the wrong types, or that cannot be rendered, is skipped (logged at `error`), not retried.
- Kafka: TLS and SASL/SCRAM only; no client certificates (mutual TLS) and no IAM authentication.
- `ListOrderEmails` rejects more than 50 distinct order ids (`INVALID_ARGUMENT`) instead of truncating.
- Health does not look at the database or Kafka once the mailbox is ready (an outage must not remove the pods), and it stays `SERVING` during the shutdown drain; the pod is taken out of the Service by Kubernetes on termination, not by the probe.
- `requirements.txt` was compiled for Python 3.13 (`--python-version 3.13`) while the image runs 3.12; it installs and runs there (verified by the image build and the local test run on Python 3.12), but the lock was not recompiled for 3.12.
