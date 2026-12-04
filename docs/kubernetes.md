# Kubernetes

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
