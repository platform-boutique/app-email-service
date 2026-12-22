# Develop & test

## Checks and commands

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
