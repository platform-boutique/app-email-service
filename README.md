# email-service

A gRPC service that handles order-confirmation emails for the platform-demo e-commerce platform. **By default it sends no real email**; sending through Amazon SES is a switch that is off, and only reaches allowlisted addresses ([Real sending](docs/sending.md)). It does two things:

1. **Kafka path (new, optional):** with `KAFKA_BROKERS` set it consumes `order.placed` events from the topic `orders.placed`, renders the order-confirmation template, logs that a confirmation was "sent" and **stores the mail in a Postgres mailbox** (`DATABASE_URL`). The mailbox is readable through a second gRPC service, `hipstershop.mailbox.MailboxService`, on the same port (the frontend shows it under `/emails`).
2. **Direct path (unchanged):** `EmailService/SendOrderConfirmation`, used by `checkout-service` while Kafka is off: renders the template to prove the order data is valid, logs the request, writes nothing to the mailbox.

With `KAFKA_BROKERS` empty (the default) the service behaves as before; the mailbox is then simply empty.

Part of the [platform-demo](https://github.com/platform-boutique) platform — microservices, observability (LGTM stack), GitOps (Argo CD), policy enforcement (Kyverno), infrastructure provisioning (Crossplane) and an internal developer portal (Backstage). See the master `README.md` in the platform-demo root for the whole-system view.

## At a glance

| | |
|---|---|
| **Language / runtime** | Python 3.12 in the image (3.13 pinned for local dev), `grpcio`, Jinja2, `kafka-python` (pure Python), `psycopg` 3 with `psycopg-pool` |
| **Image** | `mladenovskistefan/email-service` |
| **Protocol / port** | gRPC (HTTP/2, plaintext) on `8080` |
| **Metrics** | Pushed over OTLP/gRPC to Alloy → Mimir every 15 s (no scrape endpoint). Dashboard names: `rpc_server_duration_seconds_{bucket,count,sum}`, `rpc_server_requests_total`, `rpc_server_active_requests`, `build_info`, `python_*` runtime metrics |
| **Health** | `grpc.health.v1.Health/Check` on `8080`: `NOT_SERVING` until the mailbox database is connected and migrated, then `SERVING` (always `SERVING` without `DATABASE_URL`) |
| **State** | Postgres mailbox (`DATABASE_URL`); the service itself keeps no state, so several replicas can run |
| **Depends on** | Optional: Kafka (`KAFKA_BROKERS`, topic `orders.placed`) together with Postgres (`DATABASE_URL`), OTLP collector, Pyroscope. Without Kafka and without a database URL the service starts and answers |
| **Called by** | `checkout-service` (`SendOrderConfirmation`, only while Kafka is off), `frontend` (`MailboxService`). Consumes `orders.placed` (published by checkout) |
| **gRPC reflection** | Enabled (`grpcio-reflection`, v1alpha) for `EmailService`, `MailboxService` and `Health`: `grpcurl -plaintext localhost:8080 list` works without the proto files |

## API

Package `hipstershop`, service `EmailService` ([`proto/email.proto`](proto/email.proto)); health in [`proto/health.proto`](proto/health.proto).

| Method | Request | Response | Behaviour |
|---|---|---|---|
| `SendOrderConfirmation` | `{ string email, OrderResult order }` | `Empty` | Renders `templates/confirmation.html` with the order (autoescaped); on success logs "A request to send order confirmation email to <email> has been received."; on template or unexpected error sets gRPC `INTERNAL` |

The rendered HTML is discarded. The template used to read `street_address_1` / `street_address_2` (not in the `Address` message) and printed money as `8. 99 USD`; it now reads `street_address` and `state` and shows **`$8.99`** for USD and `5.25 EUR` (amount, then code) for other currencies: always 2 decimals, nanos rounded half up, thousands separated. This path has only product ids and no total, so the item column falls back to the id and the total is items + shipping. This path does **not** write to the mailbox.

### The confirmation mail (HTML and plain text)

Both bodies come from `templates/confirmation.html` / `confirmation.txt` (shared macros in `templates/_macros.jinja`) and show: order id and tracking id once, the shipping address without empty parts (`street, city, state, country zip`), an items table (**name**, quantity, unit price, line total; the product id is never shown for an event), a Shipping row and a Total row (`event.total`; computed for the gRPC path). The HTML uses inline styles only, no `<style>`, `<link>`, script or external resource (it is shown in a sandboxed iframe); every value is HTML-escaped exactly once (a test renders a `<script>` product name inert).

### MailboxService (same port)

Package `hipstershop.mailbox`, service `MailboxService` ([`proto/mailbox.proto`](proto/mailbox.proto)); additive to the existing API.

| Method | Request | Response | Behaviour |
|---|---|---|---|
| `ListOrderEmails` | `{ repeated string order_ids }` | `{ repeated OrderEmail emails }` | The mails of the given orders, **newest first, without bodies** (`html_body` / `text_body` empty). Unknown ids give nothing; an empty request gives an empty list; empty and repeated ids are ignored; **more than 50 distinct ids = `INVALID_ARGUMENT`**. The caller (the frontend) must pass only order ids the visitor owns |
| `GetOrderEmail` | `{ email_id, order_id }` | `OrderEmail` | One mail **with** bodies. Unknown id, empty ids and "the mail belongs to another order" all answer `NOT_FOUND` / `email not found` |

Database errors answer `UNAVAILABLE`; a read is bounded at 0.9 s (less when the RPC has less time left), below the callers' 1 to 1.5 s deadlines. The RPC metrics carry `rpc_service="hipstershop.mailbox.MailboxService"`.

### Kafka consumer (`orders.placed`)

Active only when `KAFKA_BROKERS` is non-empty. Event format: a JSON object with `schema_version` 1, `event_type` `order.placed`, `event_id` (UUID v5 of the order id), `order_id`, `email` and the order fields the template renders (parsed in `src/consumer.py`, examples in `tests/test_consumer.py`).

| Situation | Behaviour |
|---|---|
| New consumer group | Starts at the **earliest** offset |
| Valid event | Render HTML (the same template and code as the gRPC path) and a plain-text twin, store the mail, log `A request to send order confirmation email for order=<id> has been received (orders.placed[<partition>]@<offset>).`, **then** commit the offset (manual commit, one record at a time) |
| Same `event_id` again (republish, redelivery, rebalance, also on another replica) | `ON CONFLICT (event_id) DO NOTHING` on the UNIQUE `event_id`: nothing new is stored, offset committed, `info` log "duplicate event" |
| Malformed JSON, not an object, `schema_version` missing/invalid/not 1, other `event_type`, missing `event_id` / `order_id` / `email` | `warn` log with topic/partition/offset and the reason (never the payload), record skipped and committed |
| Event whose fields have the wrong types or cannot be rendered | `error` log with order id and offset, skipped (retrying cannot help) |
| Database failure (unreachable, timeout, failover, ...) | Retried in place with backoff 1 s .. 30 s, `error` log per attempt; **never skipped**, nothing committed until stored |
| A mail the database can never hold (a NUL byte, an over-long id; SQLSTATE classes 22, 23, 54) | `error` log with order id and offset, skipped (retrying cannot help) |
| Commit fails | Retried with backoff; after a rebalance the record is simply redelivered (idempotent) |
| Broker not reachable at start / later | The client is created in a loop (2 s bootstrap timeout, backoff 1 s .. 30 s, `info` log on the first and every 10th attempt) and reconnects on its own; gRPC and health are unaffected (health stays `SERVING`) |
| Topic does not exist yet | `info` log once, waits; the topic is picked up at the next metadata refresh (`metadata_max_age_ms` = 30 s). The consumer **never creates topics** (`allow_auto_create_topics=False`): the platform declares it |
| `SIGTERM` | The current record is finished and committed, the consumer leaves the group and closes, the process exits `0`; anything still running after the 7.5 s window is abandoned and redelivered (see shutdown) |

Neither the consumer nor the gRPC path logs the recipient or the address (the gRPC path logs `order=<id>`). Library log lines, the Kafka client's included, go through the same JSON format (warnings and errors only), identical lines are rate limited to one per minute. Counts are also metrics, pushed over OTLP like the RPC metrics (this service has no `/metrics`): `email_events_processed_total{outcome}` (`stored`, `duplicate`, `skipped`; all three start at 0) and `kafka_consumer_lag`, see Observability. Records that fail and are retried are not counted (they are `error` log lines).

With real sending on, the new mail of an allowed recipient is also queued for Amazon SES, in the transaction that stores it; the offset never waits for SES ([Real sending](docs/sending.md)).

**Connection and rights.** TLS and SASL/SCRAM come from `KAFKA_SECURITY_PROTOCOL` and its companions (see Configuration). On the brokers the service's user needs `Read` and `Describe` on the topic and `Read` on its consumer group, and nothing else: it never creates topics, so it needs no `Create` right. An untrusted broker certificate shows up as the Kafka client's own `error` lines (rate limited). A refused password often does not: the client may only see a lost connection, so from the third failed attempt (then every tenth) the service logs a `warning` that names the settings to check; the reason is in the broker's log. In both cases the consumer keeps retrying and health stays `SERVING`.

## Configuration

| Variable | Default | Description |
|---|---|---|
| `PORT` | `8080` | gRPC listen port |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | unset (telemetry off) | OTLP/**gRPC** endpoint for **traces, metrics and logs**: an absolute `http(s)://host:port` URL, e.g. `http://alloy.monitoring.svc.cluster.local:4317`. Telemetry is on only when this is a valid URL; empty or malformed means off (never a crash). The old `COLLECTOR_SERVICE_ADDR` and `ENABLE_TRACING` are no longer read |
| `OTEL_LOGS_EXPORTER` | unset (logs are pushed too) | `none` (any case) stops the OTLP **log** push only; the logs stay on stdout, traces, metrics and profiles are unchanged. Set it in the cluster, where logs are collected from stdout. Other values change nothing |
| `OTEL_SDK_DISABLED` | — | `true` (trimmed, any case) forces everything off: telemetry and profiling, even with an endpoint set |
| `OTEL_METRIC_EXPORT_INTERVAL` | `15000` | Milliseconds between metric pushes |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `grpc` (fixed) | Not read: the exporters are the OTLP/gRPC ones, built in code (`http/protobuf` is not supported). Listed because the standard names it |
| `OTEL_RESOURCE_ATTRIBUTES` | — | Extra resource attributes (`key=value,key=value`), read by the OpenTelemetry SDK and added to every signal. The service's own attributes (`service.name`, `service.version`, `service.namespace`, `deployment.environment`, `service.instance.id`) win over the same keys here (checked 2026-11-22) |
| `OTEL_TRACES_SAMPLER` / `OTEL_TRACES_SAMPLER_ARG` | SDK default (`parentbased_always_on`) | Read by the OpenTelemetry SDK, e.g. `parentbased_traceidratio` with `0.1` (checked 2026-11-22) |
| `OTEL_SERVICE_NAME` | `email-service` | `service.name` — becomes the Prometheus `job` and the Loki `service_name`; keep the default, dashboards depend on it |
| `SERVICE_VERSION` | `dev` | `service.version` resource attribute, the `version` log field and the Pyroscope `version` tag |
| `SERVICE_COMMIT` | `unknown` | Commit id, logged once at start (`message: "starting"`); set it at deploy time |
| `DEPLOYMENT_ENVIRONMENT` | `local` | `deployment.environment` resource attribute and the Pyroscope `environment` tag |
| `LOG_LEVEL` | `info` | `debug`, `info`, `warning` (or `warn`) or `error`, case-insensitive; an unknown value means `info` |
| `PYROSCOPE_ADDR` | unset (profiling off) | Profiles use the Pyroscope SDK push protocol (**not** OTLP): an absolute `http(s)://` URL, e.g. `http://pyroscope:4040`, or Alloy. There is no default address; profiling is on only when this is a valid URL. Tags: `service_name`, `version`, `environment` |
| `ENABLE_PROFILING` | — | `0` forces profiling off even with `PYROSCOPE_ADDR` set; `1` alone starts nothing |
| `KAFKA_BROKERS` | empty (Kafka off) | Comma separated bootstrap servers, e.g. `kafka:9092`. Empty or unset = the `orders.placed` consumer is off and the service behaves as before |
| `KAFKA_CONSUMER_GROUP` | `email-service` | Consumer group of the consumer |
| `KAFKA_TOPIC_PREFIX` | empty | Put in front of the topic name, `dev.` gives `dev.orders.placed`, so several environments can share one cluster; blanks around it are ignored. Letters, digits, `.`, `_`, `-` only; anything else (checked when `KAFKA_BROKERS` is set) stops the start with an error (exit 1, one JSON log line). Unset or empty: the topic is `orders.placed`, as before. Must be the same value in checkout-service and order-service, which build the topic name the same way |
| `KAFKA_SECURITY_PROTOCOL` | empty (`PLAINTEXT`) | `PLAINTEXT`, `SSL`, `SASL_PLAINTEXT` or `SASL_SSL`. Unset or empty: plaintext without authentication, as before. In the cluster `SASL_SSL`. The broker certificate and host name are always verified. The `KAFKA_SASL_*` / `KAFKA_SSL_CA_FILE` variables are read only when `KAFKA_BROKERS` is set; an incomplete or unknown combination stops the start (exit 1, one JSON log line), a variable the protocol does not use gives one warning |
| `KAFKA_SASL_MECHANISM` | — | `SCRAM-SHA-512` or `SCRAM-SHA-256`; required with `SASL_*` |
| `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` | — | Required with `SASL_*`. The password is a secret: taken as it is, never logged, read at start (a rotated one needs a restart) |
| `KAFKA_SSL_CA_FILE` | empty (system trust store) | PEM file with the CA that signed the brokers' certificates (`SSL` / `SASL_SSL`) |
| `DATABASE_URL` | empty | Postgres connection string of the mailbox, e.g. `postgres://email:<password>@host:5432/email?sslmode=verify-full&sslrootcert=/path/ca.pem` (TLS and every other connection option come from the URL; percent-encode special characters of the password). **Required with `KAFKA_BROKERS` set** (else exit 1); with Kafka off and no URL there is no mailbox and the mailbox RPCs answer empty. The schema is versioned: forward-only migrations run at start (`schema_migrations` table, safe with several replicas starting at once); a database newer than the release stops the process. An unusable URL is exit 1; a database that is not there is waited for (health `NOT_SERVING` until the mailbox is ready). `connect_timeout` defaults to 5 s unless the URL sets it |
| `SES_SENDING_ENABLED` | off | `true` sends the confirmations of `orders.placed` events through Amazon SES; needs `SES_FROM_ADDRESS`, `AWS_REGION` and `DATABASE_URL` (see [Real sending](docs/sending.md)) |
| `SES_ALLOWED_RECIPIENTS` | empty (nobody) | Comma separated full addresses that may be sent to |
| `SES_FROM_ADDRESS` | — | The verified SES identity mails are sent from; required with sending on |
| `AWS_REGION` / `AWS_DEFAULT_REGION` | — | SES region; required with sending on. Credentials come from the AWS default chain (IRSA in the cluster) |

Notes:

- The only secrets are the password inside `DATABASE_URL` and, with SASL, the Kafka password. No mail-server settings and no AWS keys are configured.
- Telemetry is **pushed**, not scraped: traces, metrics and logs share one OTLP/gRPC endpoint (Alloy); profiles go to Pyroscope (via Alloy). `service.instance.id` is the pod hostname, so replicas stay distinct in Mimir.
- The former Prometheus endpoint (`METRICS_PORT`) no longer exists. Logs go to stdout as JSON lines and, with telemetry on and without `OTEL_LOGS_EXPORTER=none`, are additionally exported over OTLP with trace ids.
- With everything unset the service starts with telemetry and profiling off: the OTel SDK and exporters are not even imported, the RPC metric instruments are API no-ops, and the startup line is `{"message":"starting", ... "telemetry":"telemetry off, profiling off"}` (tests run the real server and check it; not re-checked in the image).
- With an endpoint set but no reachable collector, the exporters' retry errors are JSON lines on stdout (repeats rate limited) and the service keeps serving. Resource attributes on every signal: `service.name`, `service.version`, `service.namespace=everly`, `deployment.environment`, `service.instance.id` (hostname).

## Container image

Multi-stage [`Dockerfile`](Dockerfile):

| Stage | Base | What happens |
|---|---|---|
| builder | `python:3.12-alpine` | installs `g++`/`linux-headers`, `pip install -r requirements.txt` (fully pinned), **compiles the protos** (`email.proto`, `mailbox.proto`) with `grpc_tools.protoc` into `generated/` and patches the relative import in `email_pb2_grpc.py` and `mailbox_pb2_grpc.py` (both import their `_pb2` module absolutely) |
| runtime | `python:3.12-alpine` | copies site-packages, generated stubs (`/app/src/generated`), `src/`, `templates/`; runs as non-root; no volume, nothing is written to disk |

- **Entrypoint:** `python src/server.py` (working dir `/app`; `src/` is on `sys.path`, so `from generated import …` resolves).
- **User:** numeric `USER 10001:10001` (`appuser`/`appgroup`, created with these fixed ids; `id` in the container prints `uid=10001(appuser) gid=10001(appgroup)`). Build args `SERVICE_VERSION` (default `dev`) and `SERVICE_COMMIT` (default `unknown`) set the OCI labels `version`/`revision` (plus `source`, `licenses=Apache-2.0`) and the ENV of the same names.
- **EXPOSE:** `8080` only.
- **Docker `HEALTHCHECK`:** exec form (no shell): Python `grpc.channel_ready_future` against `localhost:$PORT`, 8080 when `PORT` is unset or empty.
- **Image size:** 263 MB on disk, 69.5 MB content (`docker images`, local build on 2026-12-04; `main` before the Postgres and SES changes: 190 MB / 46.7 MB). About 31 MB of the difference on disk is `botocore`.
- **Kafka client:** `kafka-python` 3.0.11 (pure Python, no dependencies). `confluent-kafka` was rejected because PyPI has no `musllinux` wheel for it (checked with `pip download --only-binary=:all: --platform musllinux_1_2_x86_64`; only `manylinux`), so it would need a source build against `librdkafka` on `python:3.12-alpine`. `kafka-python` 3.0.12 is newer but was released 2026-10-26, less than 7 days before the pin.
- **Reproducibility:** the image installs from the fully pinned `requirements.txt` (compiled from `requirements.in` with `uv`), so transitive versions no longer float between builds. The lock was not regenerated in this change, so its transitive pins are older than what the unpinned build used to pull (e.g. `wrapt 1.17.3` instead of `2.5.1`).
- **Build context:** [`.dockerignore`](.dockerignore) keeps `.git`, tests, docs, caches and locally compiled stubs out of the context.
- **Postgres client:** `psycopg` 3 with the `psycopg-binary` wheel (musllinux; it bundles libpq) and `psycopg-pool`. A CA file named in `DATABASE_URL` (`sslrootcert`) has to be mounted.
- The generated stubs are **not** in git; they only exist after the Docker build (see local dev below).

## Kubernetes deployment notes

**Workload:** stateless; the mailbox is in Postgres, so any number of replicas can run (they share the consumer group, so the topic's partitions are split between them). Needs a database of its own (`DATABASE_URL`) when Kafka is on. The Helm chart does **not** set `DATABASE_URL` or mount a database CA yet.

**Ports to declare**

| Name | Port | Protocol | Expose via Service? |
|---|---|---|---|
| `grpc` | `8080` | TCP (HTTP/2) | Yes — `checkout-service` and `frontend` dial `email-service:8080` |

**Service DNS name expected by callers:** `email-service` (`checkout-service`: `EMAIL_SERVICE_ADDR=email-service:8080`). `recommendation-service` also listens on `8080` — different Service, no clash.

**Probes**

```yaml
readinessProbe:
  grpc: { port: 8080 }
  initialDelaySeconds: 3
  periodSeconds: 5
livenessProbe:
  grpc: { port: 8080 }
  periodSeconds: 10
  failureThreshold: 3
```

**Graceful shutdown:** `SIGTERM` (and `SIGINT`) is handled even as PID 1. All work in flight gets one window of 7.5 s, in parallel: running RPCs finish (`server.stop(7.5)`), the Kafka consumer finishes its current record, commits (5 s per attempt) and leaves the group (2 s), and a running SES call (2 s connect, 5 s read) finishes and records its result. What is still running afterwards is abandoned: an uncommitted record is redelivered, a send without a recorded result becomes `unknown`. Then telemetry is flushed (at most 2 s, also when the collector is unreachable), the database pool is closed (0.2 s) and the process exits `0`: within 10 s of `SIGTERM` in the worst case, at once when nothing is in flight. The pod needs `terminationGracePeriodSeconds` of the preStop sleep plus 10 s plus a margin: **20** with the chart's `preStopSleepSeconds: 5` (the chart still says 5).

**Security context**

```yaml
securityContext:
  runAsNonRoot: true
  runAsUser: 10001
  runAsGroup: 10001
  allowPrivilegeEscalation: false
  capabilities: { drop: ["ALL"] }
  readOnlyRootFilesystem: true   # nothing is written to disk
```

**Resources** — requests sized from measured idle usage in the test stack (see the chart's `values.yaml` for limits):

```yaml
resources:
  requests: { cpu: 100m, memory: 64Mi }
  limits:   { cpu: "500m", memory: 192Mi }
```

Measured on 2026-12-04 (`docker stats`, three replicas after a few mails, SES sending on): about 64 MiB per replica with telemetry off, 73 MiB with telemetry and profiling on. Not measured under load.

**Config / secrets:** `KAFKA_BROKERS`, `KAFKA_CONSUMER_GROUP`, `KAFKA_TOPIC_PREFIX`, `KAFKA_SECURITY_PROTOCOL` (`SASL_SSL`), `KAFKA_SASL_MECHANISM`, `KAFKA_SASL_USERNAME`, `KAFKA_SASL_PASSWORD` (secret), `KAFKA_SSL_CA_FILE` (the broker CA mounted), `DATABASE_URL` (secret; `sslmode=verify-full` with the database CA mounted). The mailbox holds recipient addresses and order contents in clear text in the database. For real sending (production only): `SES_SENDING_ENABLED`, `SES_ALLOWED_RECIPIENTS`, `SES_FROM_ADDRESS`, `AWS_REGION`, a service account with the IAM role (IRSA) and egress to the SES and STS endpoints.

**Telemetry:** pushed, not scraped — OTLP/gRPC to Alloy (`global.monitoring.otlpEndpoint`), profiles to Alloy `:4040`. Metrics carry `job="email-service"` and `instance=<pod>`; no scrape annotations or `ServiceMonitor` are needed.

**Helm chart:** [`platform-demo-helm/email-service`](https://github.com/platform-boutique/platform-demo-helm/tree/main/email-service) (built on the shared `platform-common` library chart). It ships with HA defaults — 2 replicas,
HPA, PodDisruptionBudget, topology spread, NetworkPolicy, restricted pod security context, probes and the full env contract (see Configuration) —
and was verified under the `restricted` Pod Security Standard on the earlier local 3-node kind cluster (since retired). The platform now targets AWS EKS, where this chart has not been deployed or verified yet.

**Deployment and admission policies:** Argo CD deploys the chart from `platform-demo-helm` (`envs/<env>/values/email-service.yaml` pins the image digest; promotion is a pull request). In the cluster Kyverno enforces, for this service: pods named `app.kubernetes.io/name: email-service` that run under the ServiceAccount of the same name (Cilium derives the network identity from that label), an image from this repository pinned by digest and signed by our release pipeline, a read-only root filesystem, resource requests and a memory limit, readiness and liveness probes and no API token. The Helm CI evaluates the rendered chart against these policies before merge; see [`platform-demo-helm/policies`](https://github.com/platform-boutique/platform-demo-helm/tree/main/policies).

## Observability

| Signal | Implementation | Destination |
|---|---|---|
| **Traces** | OpenTelemetry SDK, `GrpcInstrumentorServer`, OTLP/gRPC exporter (`BatchSpanProcessor`); only when telemetry is on | Alloy `:4317` → Tempo |
| **Metrics** | Hand-rolled RPC instruments, `PeriodicExportingMetricReader` over OTLP/gRPC every 15 s (replaces the Prometheus reader) | Alloy → Mimir |
| **Logs** | Python `logging` with an own stdlib JSON formatter (`src/logsetup.py`) to stdout (always) **and** an OTel `LoggingHandler` (OTLP/gRPC, with trace ids; only when telemetry is on and `OTEL_LOGS_EXPORTER` is not `none`) | Alloy → Loki |
| **Profiles** | `pyroscope-io`, tags `service_name`, `version`, `environment`; only when `PYROSCOPE_ADDR` is a valid URL | Alloy `:4040` → Pyroscope |

Metric names: `rpc_server_duration_seconds_{bucket,count,sum}` (buckets 1 ms … 10 s; the unit `s` yields `_seconds`), `rpc_server_requests_total`, `rpc_server_active_requests` (labels `rpc_system`, `rpc_service`, `rpc_method`, `rpc_grpc_status_code`; `rpc_service` is `hipstershop.EmailService` or `hipstershop.mailbox.MailboxService`). Consumer metrics (pushed over OTLP like the rest, only with `KAFKA_BROKERS` set): `kafka_consumer_lag{group,topic,partition}` (high watermark minus position, refreshed after every poll of the consumer thread, removed when the consumer stops) and `email_events_processed_total{outcome}` (`stored`, `duplicate`, `skipped`). With SES sending on: `email_ses_sends_total{outcome}` (`sent`, `retry`, `failed`, `unknown`, `blocked`; all start at 0). `build_info{service,version,commit}` is always 1 (version and commit from `SERVICE_VERSION` / `SERVICE_COMMIT`, `dev` / `unknown` when unset). Runtime metrics (standard library only): `python_process_resident_memory_bytes`, `python_process_cpu_seconds_total`, `python_process_uptime_seconds`, `python_process_open_fds`, `python_threads`, `python_gc_collections_total{generation}`, `python_gc_objects_collected_total{generation}`. The consumer also reports through logs: one `info` line per stored mail (`order=<id>`, `orders.placed[<partition>]@<offset>`), `warn` for skipped records, `error` for retried failures. The payload (email, address) is never logged, on neither path (the gRPC path logs `order=<id>` since the observability change). Each stdout line is one valid JSON object (quotes and newlines are escaped; a test asserts this) with `timestamp` (RFC3339 UTC, milliseconds, e.g. `2026-11-13T10:00:00.123Z`), `severity` (`debug`, `info`, `warning`, `error`), `message`, `service`, `version`, `trace_id` and `span_id` (hex, only while a span is active, never empty or zero) and `error` (string, on errors). The former keys `name` and the epoch-float `timestamp` are gone. There is no `request_id` (this service has none). `LOG_LEVEL` sets the level. Where there is a traceback it is the string `stack` inside the same object (at most the last 8000 characters). Uncaught exceptions, also at import time, in a thread or in `__del__`, are one JSON line (`message: "uncaught exception..."`, `error`, `stack`), exit code 1 for the main thread. Library loggers (warnings and errors) and `warnings.warn` are JSON lines too, and gRPC's C core is silenced (`GRPC_VERBOSITY=NONE` unless set): nothing is expected on stderr. A crash of the interpreter itself or a kill cannot be formatted. Every record is redacted before it is written or pushed: e-mail addresses become `[email]`, passwords in connection strings `[redacted]`. The service gets no session ids or search text; the `user_id` of an event is never logged.

**Kafka trace context (OBS-61).** The consumer extracts W3C `traceparent`/`tracestate` from `record.headers` (kafka-python: list of `(key, bytes)`) and handles each record in a CONSUMER span `orders.placed process` that is a child of the producer span (attributes `messaging.system=kafka`, `messaging.destination.name`, `messaging.operation=process`, `messaging.consumer.group.name`, partition, offset, and `email.outcome`), so the order is one trace from the browser through checkout, Kafka and this service, and the log lines of the message carry its `trace_id`/`span_id`. Missing, non-UTF-8 or malformed headers start a new root trace (there is nothing to link to) and never break consumption. gRPC calls get a server span from `GrpcInstrumentorServer`, and the handler's log lines carry its ids (tested in-process with an in-memory exporter). With telemetry off the ids of an incoming header still appear in the log lines of that message (API-only, non-recording span). Metrics stay OTLP-pushed RPC metrics; there is no scrape endpoint on purpose (the Go services serve `/metrics` on 9090, this service delivers RED metrics over OTLP).

Every series carries `job="email-service"` (from `service.name`) and `instance=<pod name>` (`service.instance.id`), which is what the Grafana dashboards select on. Logs land in Loki with `service_name="email-service"` and trace/span ids, so a log line links to its trace.

## Running locally

Requirements: Python 3.12 (what the image runs; `uv venv --python 3.12 .venv && uv pip install --python .venv/bin/python -r requirements.txt -r requirements-dev.txt`) or 3.13 (`.python-version`, what the lock was compiled for), Docker, [`grpcurl`](https://github.com/fullstorydev/grpcurl).

```bash
python -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt -r requirements-dev.txt

# generate the gRPC stubs (what the Dockerfile does) — required before running from source
mkdir -p src/generated && python -m grpc_tools.protoc -I proto \
  --python_out=src/generated --grpc_python_out=src/generated proto/email.proto proto/mailbox.proto
touch src/generated/__init__.py
sed -i 's/^import email_pb2 as email__pb2/from . import email_pb2 as email__pb2/' src/generated/email_pb2_grpc.py
sed -i 's/^import mailbox_pb2 as mailbox__pb2/from . import mailbox_pb2 as mailbox__pb2/' src/generated/mailbox_pb2_grpc.py

python src/server.py          # run (telemetry and profiling off unless their variables are set)
pytest                        # tests (pytest.ini sets pythonpath=src)
# tests/test_lifecycle.py compiles the proto into a temp dir itself (needs grpcio-tools from requirements.txt), starts
# the real server with every telemetry variable unset, checks the JSON log lines and that SIGTERM exits 0
# the mailbox tests compile both protos into a temp dir too (the `stubs` fixture), so `pytest` needs no generated stubs
# tests that need a real Postgres are skipped unless asked for; PG_INTEGRATION=1 starts and removes its own
# postgres:17-alpine container (needs docker), or point TEST_DATABASE_URL at a server where the user may create databases:
PG_INTEGRATION=1 pytest
# integration tests against a real broker are skipped unless asked for; they start and remove their own
# apache/kafka:4.3.2 container on 127.0.0.1:19093 (needs docker and the image); they store into a real Postgres:
KAFKA_INTEGRATION=1 PG_INTEGRATION=1 pytest tests/test_kafka_integration.py
ruff check . && ruff format --check .      # lint (line length 120)

docker build -t email-service .
docker run --rm -p 8080:8080 email-service
# with a database and a broker (KAFKA_BROKERS empty = Kafka off)
docker run --rm -p 8080:8080 -e KAFKA_BROKERS=host.docker.internal:9092 \
  -e DATABASE_URL='postgres://email:email@host.docker.internal:5432/email?sslmode=disable' email-service
```

To regenerate pinned deps: `uv pip compile requirements.in -o requirements.txt` (the lockfile header shows `uv` was used).

### Manual gRPC testing (reflection is on; `-proto` also works)

```bash
grpcurl -plaintext -proto proto/email.proto -d '{
  "email": "test@example.com",
  "order": {
    "order_id": "ord-123",
    "shipping_tracking_id": "track-456",
    "shipping_cost": {"currency_code": "USD", "units": 8, "nanos": 990000000},
    "shipping_address": {"street_address": "1 Main St", "city": "Brooklyn", "state": "NY", "country": "US", "zip_code": 11201},
    "items": [{"item": {"product_id": "OLJCESPC7Z", "quantity": 1}, "cost": {"currency_code": "USD", "units": 19, "nanos": 990000000}}]
  }
}' localhost:8080 hipstershop.EmailService/SendOrderConfirmation

grpcurl -plaintext -proto proto/health.proto localhost:8080 grpc.health.v1.Health/Check

# the mailbox (needs a stored mail, i.e. Kafka on and an order.placed event consumed)
grpcurl -plaintext -proto proto/mailbox.proto -d '{"order_ids": ["ord-123"]}' localhost:8080 hipstershop.mailbox.MailboxService/ListOrderEmails
grpcurl -plaintext -proto proto/mailbox.proto -d '{"email_id": "<id from the list>", "order_id": "ord-123"}' localhost:8080 hipstershop.mailbox.MailboxService/GetOrderEmail
```

## Develop

Requirements: Python 3.12 (what the image runs) or 3.13 (`.python-version`), [uv](https://github.com/astral-sh/uv) for the virtualenv, Docker for the image and the Kafka integration test, Python 3.12 for the docs check. The commands below are the ones the shared pipeline (`platform-demo-workflows`, `service-ci-python`) runs, so a failure can be reproduced without pushing. Setup: `uv venv --python 3.12 .venv && uv pip install --python .venv/bin/python -r requirements.txt -r requirements-dev.txt` (the venv for the table below was made outside the repository). `Running locally` above has the run commands.

| Step | Command | Result on 2026-12-04 |
|---|---|---|
| Format and lint | `ruff format --check . && ruff check .` (the shared pipeline installs ruff with the version it pins) | run (ruff 0.17.0, the pinned CI version, from a separate venv): all checks passed, 50 files already formatted |
| Unit tests | `pytest` (`pytest.ini` sets `pythonpath=src`; the tests compile the protos into a temp dir, so no generated stubs are needed); `PG_INTEGRATION=1` adds the tests against a real Postgres. `pytest --cov=src` prints coverage (pytest-cov is a dev dependency, report only) | run on Python 3.12.3 with `KAFKA_INTEGRATION=1 PG_INTEGRATION=1`: 411 passed, none skipped, coverage 86% (`consumer.py` 95%, `mailbox_store.py` 97%, `ses_sender.py` 97%, `server.py` 51%, `telemetry.py` 62%). Python 3.13.18 (`python:3.13-slim` container), without Postgres as the CI test job has none: 338 passed, 73 skipped; with Postgres: 404 passed, 6 skipped (Kafka), 1 failed (`test_a_locked_table_ends_in_the_server_side_statement_timeout`). Timing tests can fail on this development host: its (WSL2) wall clock jumps by more than a minute every few seconds, and a 500 ms `statement_timeout` measured on the Postgres server stretched to 76 s across one such jump |
| Kafka integration tests | `KAFKA_INTEGRATION=1 PG_INTEGRATION=1 pytest tests/test_kafka_integration.py` (starts and removes its own `apache/kafka:4.3.2` container on 127.0.0.1:19093 and a Postgres) | run as part of the 3.12 run above: 6 passed (late broker, event to mail through the real servicer, duplicate, restart resumes at the committed offset, new group reads from the earliest offset, malformed and unsupported records skipped). The tests keep two fixed waits that assert "nothing happens" (8 s with no broker, 3 s after the resumed consumer); they can only pass too early, never fail on timing |
| Proto stubs | the `grpc_tools.protoc` command and the two `sed` lines in Running locally (what the Dockerfile does) | run by the image build (and by the test suite in a temp dir) |
| Security scan | `bandit -r src/ -c pyproject.toml` | run (bandit 1.9.4 from a separate venv): exit 0, no issues |
| Dependency audit | `pip-audit -r requirements.txt` | run (pip-audit 2.10.1): no known vulnerabilities found |
| Image | `docker build --platform linux/amd64 -t platform-demo/email-service:local .` | run (`--pull`, commit `0cff720`): built, 263 MB on disk (69.5 MB content), user `10001:10001`, exec-form HEALTHCHECK healthy in both stacks below |
| Image scan | `trivy image --severity CRITICAL,HIGH --exit-code 1 platform-demo/email-service:local` | run (Trivy 0.76.1, `--scanners vuln,secret`): exit 0, no CRITICAL or HIGH findings |
| Secret scan | `pre-commit run --all-files` (`.pre-commit-config.yaml`, gitleaks) or `gitleaks git --redact` | run with the gitleaks binary of the pre-commit cache (`gitleaks git --redact`, full history): no leaks found |
| Workflow lint | `actionlint` | not run (the workflows are not changed) |
| Docs | `mkdocs build --strict` (mkdocs 1.6.1 + mkdocs-techdocs-core 1.7.1, Python 3.12 venv) and the link check `python3 -I tools/check-md-links.py .` from `platform-demo-workflows` (relative links in `README.md` and `docs/`) | run, both passed (31 relative links, 0 broken) |
| Whole shop | `local/smoke.sh` on `local/compose.yaml` (the local stack of the workspace, not part of this repository) | run with this image on empty volumes: `SMOKE PASSED`, 89 passed, 0 failed, including the mail in `/emails` and "mail stored once in email-db"; the service wrote only JSON on stdout, nothing on stderr, and stopped with exit 0 |
| Secure data services | `local/secure/verify.sh`, then 3 replicas of this image on `compose.yaml` + `compose.secure.yaml`: Kafka with SASL/SCRAM over TLS, Postgres with `sslmode=verify-full`, SES pointed at a fake endpoint, telemetry and profiling on with an unreachable collector, `OTEL_LOGS_EXPORTER=none` | run: `SECURE VERIFY PASSED` (the user `email-service` can consume and can neither produce nor create topics). Three replicas started together on an empty database: all healthy, schema version 2. A real `orders.placed` event (published by `checkout-service` on the default stack, republished here as the `checkout-service` user with a generated `traceparent`): one stored mail, one SES request; published again, then the group offsets reset to the earliest and all replicas restarted: still one mail, no further SES request. A recipient outside the allowlist: mail stored, nothing queued. Database connections TLS 1.3. `SIGTERM` during a 4 s SES call: recorded as `sent`, all three exit 0. `local/check-logs.py` passed every rule on each replica (mail lines with `trace_id`), nothing on stderr, no recipient address in a log line. A wrong SASL password: the `warning` at attempt 3, the password not in the log; an untrusted broker CA: the client's `error` lines |

## Project structure

```
├── src/
│   ├── server.py        # gRPC server (10-thread pool), EmailService + MailboxService + Health on one port, JSON logs, SIGTERM
│   ├── rendering.py     # Jinja2 rendering shared by the gRPC path and the consumer, event -> template view
│   ├── consumer.py      # orders.placed consumer (kafka-python): parse/skip rules, retry, manual commit
│   ├── mailbox_store.py # Postgres mailbox (psycopg 3 pool, versioned migrations, bounded operations), idempotent by event_id
│   ├── mailbox_service.py # MailboxService servicer
│   ├── ses_sender.py    # optional sending through Amazon SES: allowlist, send queue in Postgres, one thread per process
│   ├── kafka_settings.py # Kafka TLS and SASL/SCRAM from the environment
│   ├── telemetry.py     # telemetry contract, resource attributes, OTel traces/metrics/logs, Pyroscope, bounded shutdown
│   ├── logsetup.py      # JSON log formatter (shared field set, trace ids), LOG_LEVEL, JSON excepthooks
│   ├── kafka_trace.py   # traceparent from record.headers -> CONSUMER span
│   ├── redaction.py     # removes e-mail addresses and connection-string passwords from log records
│   ├── runtime_metrics.py # process metrics (standard library only)
│   ├── generated/       # protoc output (git: only __init__.py; real stubs are built in Docker)
│   └── __init__.py
├── templates/confirmation.html     # Jinja2 order-confirmation template (inline styles only)
├── templates/confirmation.txt      # plain-text twin, stored with the mail
├── templates/_macros.jinja         # money / address / total macros shared by both
├── proto/               # email.proto, mailbox.proto, health.proto
├── requirements.in / requirements.txt / requirements-dev.txt
├── pyproject.toml / pytest.ini / .python-version / .trivyignore
├── Dockerfile / .dockerignore
└── docs/                # TechDocs pages (mkdocs.yml in the root), docs/adr/ = decisions
```

## Verification status (what was run, what was not; cluster readiness 2026-12-04)

The latest run is in the [Develop](#develop) table above. The rows below the first are earlier runs and describe the service as it was then (SQLite mailbox before 2026-12-04):

| What | Result |
|---|---|
| Cluster readiness 2026-12-04 (Postgres mailbox, Kafka SASL/TLS, SES sending, log switch, shutdown window) | the Develop table above; the image was built from commit `0cff720`, later commits change documentation only |
| `ruff check .` and `ruff format --check .` | clean |
| Observability step 3 (2026-11-13, branch `feat/observability-step3`): `uv venv --python 3.12` (3.12.3) + `uv pip install -r requirements.txt -r requirements-dev.txt`, stubs generated into `src/generated`, `pytest` | 200 passed, 6 skipped (the Kafka integration tests, not run); new: env matrix, log golden line and trace ids (in-process gRPC server with an in-memory exporter), resource attributes, Kafka header round trip and malformed headers, consumer span plus log ids, JSON startup failure. `uvx ruff check .` and `ruff format --check .` clean. NOT run for this change: the image build, the compose stack, the integration tests with a real broker (so the header round trip with the real checkout producer is unverified), Tempo/Loki queries |
| Rollout prep 2026-11-14, merged head (origin/main merged in): `uv venv --python 3.12` + pinned requirements, stubs generated, `pytest`, `ruff check .`, `ruff format --check .`, `docker build` (image runs as `10001:10001`, then removed) | 200 passed, 6 skipped (Kafka integration tests, not run); ruff clean; build ok. With Python 3.13 (what `.python-version` and the CI gate use) 197-199 passed, 1-3 lifecycle tests failed on the loaded host (subprocess start-up/shutdown timing, load average ~19) and passed when re-run alone |
| `pytest` (no generated stubs in `src/generated`, as in CI) | 146 passed, 6 skipped (the Kafka integration tests); the pre-existing tests are unchanged except the two column-header asserts in `tests/test_template.py` ("Item No." is now "Item") and the stub compilation in the `app_dir` fixture of `tests/test_lifecycle.py`, which now includes `mailbox.proto` |
| `KAFKA_INTEGRATION=1 pytest tests/test_kafka_integration.py` against a throwaway `apache/kafka:4.3.2` | 6 passed: broker started **after** the consumer (it waits, then catches up), event to one mail listed/fetched through the real gRPC servicer, the same event twice = one mail, restart resumes after the committed offset (the second consumer processed exactly the one new record), a new group reads from the earliest offset, malformed + `schema_version` 2 records skipped and the good one behind them stored |
| Final bundle 2026-11-22 | see the Develop table above: pytest, ruff, bandit, pip-audit, the Kafka integration tests, image + Trivy, gitleaks, docs build and the whole shop (smoke 3 times, Kafka on) were run; the image was rebuilt after the template rewrite |
| `docker build -t email-service:local .` and a container smoke test (run before the template rewrite of 2026-10-31 evening; the image was not rebuilt after it) on a private docker network with a throwaway Kafka and a named volume | image 184 MB; service started before the broker was up, recovered, consumed an event (1 mail), a duplicate was ignored; `ListOrderEmails` / `GetOrderEmail` via `grpcurl -proto` returned the mail (with bodies only in `GetOrderEmail`), wrong `order_id` = `NOT_FOUND`, old `SendOrderConfirmation` still `{}`, health `SERVING` also with the broker stopped; the mailbox survived a container restart and the restart did not re-read old offsets; `docker stop` exit code 0 (about 0.6 s with Kafka up, consumer stopped within 20 ms of `SIGTERM` with Kafka down); the service restarted while the broker was gone, and a broker created afterwards was picked up (second event stored, about 40 s after the produce) |

Not run (as of 2026-12-04):

- AWS: no call to real SES or STS, no IAM policy or IRSA role; SES was a fake client in the tests and a fake HTTP endpoint in the stack.
- Kubernetes / Helm / Argo / Kyverno (the chart does not have the new settings yet, see Kubernetes) and the CI pipeline. The shared CI test job has no Postgres, so the tests that need one are skipped there.
- A real OTLP collector or Pyroscope receiving data from this build (the collector in the secure run was unreachable on purpose), and so no Tempo, Loki or Mimir queries.
- A database outage or failover against the running containers (covered by tests against a real Postgres: unreachable, frozen connection, locked table).
- A `kill -9` between store and commit, or between the SES call and its record (the replay and failure paths are covered by tests).
- Kafka or the database under load or with a large backlog.
- `actionlint`, and manual `grpcurl` calls against this image (the smoke test reads the mailbox through the frontend).

## Known limitations

- Real mail only with SES sending on (off by default), only from the Kafka path and only to allowlisted addresses; a confirmation can be missing after some failures (see [Real sending](docs/sending.md)). Bounces and complaints are not processed. Not tried against AWS.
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
