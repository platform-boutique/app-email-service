# Configuration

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
| `SES_SENDING_ENABLED` | off | `true` sends the confirmations of `orders.placed` events through Amazon SES; needs `SES_FROM_ADDRESS`, `AWS_REGION` and `DATABASE_URL` (see [Real sending](sending.md)) |
| `SES_ALLOWED_RECIPIENTS` | empty (nobody) | Comma separated full addresses that may be sent to |
| `SES_FROM_ADDRESS` | — | The verified SES identity mails are sent from; required with sending on |
| `AWS_REGION` / `AWS_DEFAULT_REGION` | — | SES region; required with sending on. Credentials come from the AWS default chain (IRSA in the cluster) |

Notes:

- The only secrets are the password inside `DATABASE_URL` and, with SASL, the Kafka password. No mail-server settings and no AWS keys are configured.
- Telemetry is **pushed**, not scraped: traces, metrics and logs share one OTLP/gRPC endpoint (Alloy); profiles go to Pyroscope (via Alloy). `service.instance.id` is the pod hostname, so replicas stay distinct in Mimir.
- The former Prometheus endpoint (`METRICS_PORT`) no longer exists. Logs go to stdout as JSON lines and, with telemetry on and without `OTEL_LOGS_EXPORTER=none`, are additionally exported over OTLP with trace ids.
- With everything unset the service starts with telemetry and profiling off: the OTel SDK and exporters are not even imported, the RPC metric instruments are API no-ops, and the startup line is `{"message":"starting", ... "telemetry":"telemetry off, profiling off"}` (tests run the real server and check it; not re-checked in the image).
- With an endpoint set but no reachable collector, the exporters' retry errors are JSON lines on stdout (repeats rate limited) and the service keeps serving. Resource attributes on every signal: `service.name`, `service.version`, `service.namespace=everly`, `deployment.environment`, `service.instance.id` (hostname).
