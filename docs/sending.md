# Real sending (Amazon SES)

Off by default. With `SES_SENDING_ENABLED=true` the confirmation of an `orders.placed` event is also sent through the SES v2 API (`SendEmail`), but only to a recipient on `SES_ALLOWED_RECIPIENTS`. The direct `SendOrderConfirmation` path never sends. Decision and alternatives: [ADR 4](adr/0004-ses-sending.md). **Nothing here has run against AWS**: the tests use fake clients and a local HTTP endpoint.

## Configuration

| Variable | Meaning |
|---|---|
| `SES_SENDING_ENABLED` | Only `true` (any case) switches sending on. Unset, empty or `false`: off, and the AWS SDK is not loaded. Any other value: off, with a warning |
| `SES_ALLOWED_RECIPIENTS` | Comma separated full addresses, compared without regard to case. No wildcards, domains or display names. Empty: nothing is sent (warning at start) |
| `SES_FROM_ADDRESS` | Required when on: a verified SES identity |
| `AWS_REGION` (or `AWS_DEFAULT_REGION`) | Required when on |
| `DATABASE_URL` | Required when on: the sent record lives next to the mailbox |

Credentials come from the AWS default chain; in the cluster that is the pod's IAM role (IRSA: `AWS_ROLE_ARN` and `AWS_WEB_IDENTITY_TOKEN_FILE`, set by EKS from the service account annotation). No access keys are configured. The SDK's own variables work as usual (for example `AWS_ENDPOINT_URL_SESV2`).

An incomplete configuration with the switch on stops the start (exit 1, one JSON log line that quotes no address).

The role needs `ses:SendEmail` on the sender identity. While the account is in the SES sandbox the recipients have to be verified identities too, and the policy may have to name them (not verified).

## How a mail gets out once

1. The consumer stores a new mail and, for an allowed recipient, a `pending` row in `email_sends` **in the same transaction**, then commits the offset. SES being slow or down never holds up the consumer, and a redelivered event stores and queues nothing.
2. One sender thread per replica claims a due row (`pending` to `sending`, `FOR UPDATE SKIP LOCKED`, so replicas never take the same one), checks the allowlist again, calls `SendEmail` once (the SDK's retries are off) and records the result.

| State | Meaning |
|---|---|
| `pending` | waiting, for the first attempt or the next one (`next_attempt_at`) |
| `sending` | claimed by a replica |
| `sent` | SES accepted it (`ses_message_id`) |
| `failed` | SES certainly does not have it and the service gave up: 30 attempts (about a day), or a request the SDK itself refuses |
| `unknown` | SES may or may not have it. **Never sent again automatically** |
| `blocked` | queued, but the recipient was no longer on the allowlist when its turn came |

| Result of the call | Next state |
|---|---|
| Accepted | `sent` |
| No connection, connect timeout, no credentials, HTTP 4xx (also throttling), HTTP 503 | `pending` again after 30 s, 60 s, ... at most 1 h; `failed` after the 30th attempt |
| No answer within the read timeout, connection lost, TLS error, any other 5xx, anything unforeseen | `unknown` |
| A claim older than 5 minutes without a result (the process died) | `unknown` |

Time limits: connect 2 s, read 5 s, one attempt per call; the same limits apply to the STS call that fetches the role's credentials, which is made before a row is claimed. Name resolution is not covered by the connect timeout. Each replica leaves at least 1 s between two calls; with several replicas the account's send rate can be exceeded, and a throttled call is retried.

## Where a mail can be missing or arrive twice

SES offers no idempotency key, so exactly once is not possible; the service chooses "rather missing than twice". The stored mail is kept in every case.

Not sent although it should have been (visible as a row and an `error` log line unless noted):

- the process is killed between the claim and the call: `unknown`, although nothing was sent;
- SES did not take the mail but the answer was lost or came too late: `unknown`;
- the database is unreachable while a result is being written and the process stops: the row expires into `unknown`, also when the result was a refusal;
- 30 refused attempts: `failed`;
- no row at all (`info` log line only for the first case): the recipient was not on the allowlist when the event was stored (adding it later sends nothing), or the event was stored by a replica that had sending off, for example during the rollout that switches it on.

Could arrive twice:

- someone puts an `unknown` row that SES had in fact accepted back to `pending`;
- SES accepted a mail and still answered 503 (the service takes 503 to mean "not accepted"; AWS does not promise that);
- the database is restored from a backup taken before a send, or replaced by an empty one while the topic is replayed.

Switching sending off keeps the `pending` rows; they are sent when it is switched on again.

## Operating it

Metric `email_ses_sends_total{outcome}` (`sent`, `retry`, `failed`, `unknown`, `blocked`; all start at 0). Log lines name the order id, never the recipient; addresses that SES quotes in an error are blanked, in the log and in `last_error`.

```sql
-- what needs a look
SELECT e.order_id, s.state, s.attempts, s.last_error, s.updated_at
FROM email_sends s JOIN emails e USING (event_id)
WHERE s.state IN ('unknown', 'failed') ORDER BY s.updated_at DESC;

-- send one again (check in SES first that it did not go out)
UPDATE email_sends SET state = 'pending', attempts = 0, next_attempt_at = now(), updated_at = now()
WHERE event_id = '<event id>' AND state IN ('unknown', 'failed');
```
