# Logging comes first so that even an import error is reported as one JSON line; telemetry must then be imported
# before anything else to patch grpc before the server is built.
import logging
import os
import signal
import sys
import threading
import time
from concurrent import futures

import logsetup

# gRPC's C core writes its own plain text lines to stderr (e.g. when the port is taken); the same failures reach the
# log as Python exceptions. Has to be set before grpc is imported.
os.environ.setdefault("GRPC_VERBOSITY", "NONE")

# ---------------------------------------------------------------------------
# Logger
# ---------------------------------------------------------------------------

_service = os.environ.get("OTEL_SERVICE_NAME", "").strip() or "email-service"
_version = os.environ.get("SERVICE_VERSION", "").strip() or "dev"
_level = logsetup.log_level(os.environ)
logger = logsetup.make_service_logger(logsetup.make_handler(_service, _version), _level)
library_handler = logsetup.make_handler(_service, _version)
logsetup.route_library_logs(library_handler, _level)
logsetup.install_excepthooks(logger)

import grpc  # noqa: E402
from grpc_health.v1 import health_pb2, health_pb2_grpc  # noqa: E402
from grpc_reflection.v1alpha import reflection  # noqa: E402
from jinja2 import TemplateError  # noqa: E402

import kafka_settings  # noqa: E402
import ses_sender  # noqa: E402

# Imported after the logger exists: these modules log through it. Importing telemetry (directly or through
# mailbox_service) patches grpc.server before create_server() runs.
import telemetry  # noqa: E402
from consumer import Backoff, KafkaNetworkNoise, OrdersPlacedConsumer, topic_name  # noqa: E402
from generated import email_pb2, email_pb2_grpc, mailbox_pb2, mailbox_pb2_grpc  # noqa: E402
from mailbox_service import MailboxServicer  # noqa: E402
from mailbox_store import ConfigError, MailboxError, MailboxStore, NoMailbox, SchemaError  # noqa: E402
from rendering import render_html  # noqa: E402
from telemetry import start_rpc_metrics  # noqa: E402

# The Kafka client's lines go the way of all library lines (the root handler above); it never logs record payloads.
# Of the network layer's reconnect noise (kafka.net, one ERROR/WARNING group per attempt, with a changing backoff in
# the text) only TLS and authentication failures are kept: without them a wrong password or CA would look like an
# unreachable broker.
library_handler.filters.insert(0, KafkaNetworkNoise())
logging.getLogger("kafka").setLevel(logging.WARNING)

# ---------------------------------------------------------------------------
# gRPC service implementation
# ---------------------------------------------------------------------------


class EmailServiceServicer(email_pb2_grpc.EmailServiceServicer):
    """The direct path: renders the confirmation and logs the request; it stores and sends nothing."""

    def SendOrderConfirmation(self, request, context):
        end_metrics = start_rpc_metrics("SendOrderConfirmation")
        try:
            order = request.order

            # Render the confirmation template
            try:
                render_html(order)
            except TemplateError as err:
                logger.error("Template rendering failed", extra={"error": str(err)})
                context.set_code(grpc.StatusCode.INTERNAL)
                context.set_details("An error occurred when preparing the confirmation mail.")
                end_metrics("13")  # INTERNAL
                return email_pb2.Empty()

            # The recipient is deliberately not logged (no PII in logs): the order id identifies the request.
            logger.info(f"A request to send order confirmation email for order={order.order_id} has been received.")
            end_metrics("0")  # OK
            return email_pb2.Empty()

        except Exception as err:
            logger.error("SendOrderConfirmation failed", extra={"error": str(err)}, exc_info=True)
            context.set_code(grpc.StatusCode.INTERNAL)
            context.set_details("Failed to send order confirmation.")
            end_metrics("13")  # INTERNAL
            return email_pb2.Empty()


class HealthServicer(health_pb2_grpc.HealthServicer):
    """NOT_SERVING until the mailbox is ready (connected and migrated), SERVING from then on.

    It does not look at the database or Kafka afterwards: an outage of either must not take the pods out of rotation.
    """

    def __init__(self, ready=lambda: True):
        self._ready = ready

    def Check(self, request, context):
        status = health_pb2.HealthCheckResponse
        return status(status=status.SERVING if self._ready() else status.NOT_SERVING)


# ---------------------------------------------------------------------------
# Bootstrap
# ---------------------------------------------------------------------------


# Seconds the work in flight gets after SIGTERM: RPCs (before they are cancelled), the consumer's current record and
# the SES call that is running (all in parallel, one window). The longest of these is a call to SES (2 s connect + 5 s
# read); a store (5 s) fits too. With the telemetry flush (at most 2 s) and closing the pool (0.2 s) the process is gone
# within 10 s of SIGTERM (CODE-04). The pod's terminationGracePeriodSeconds has to cover that plus the preStop sleep.
SHUTDOWN_GRACE_SECONDS = 7.5
STORE_CLOSE_SECONDS = 0.2

# Waits between attempts to reach the mailbox database at start (doubling up to the maximum).
PREPARE_BACKOFF_SECONDS = (1.0, 10.0)


def install_signal_handlers(stop_event: threading.Event) -> None:
    """SIGTERM/SIGINT set stop_event. Needed because PID 1 in a container ignores signals without a handler."""

    def _handler(signum, _frame):
        logger.info(f"Received {signal.Signals(signum).name}, shutting down")
        stop_event.set()

    signal.signal(signal.SIGTERM, _handler)
    signal.signal(signal.SIGINT, _handler)


def shutdown(server, workers=None, grace: float = SHUTDOWN_GRACE_SECONDS) -> None:
    """Stop accepting RPCs, let in-flight ones finish for up to `grace` seconds, then flush telemetry.

    The background work (already told to stop through stop_event) finishes in parallel within the same `grace`:
    the consumer finishes its current message, commits and closes; the SES sender finishes its call and records the
    result. After that the daemon threads are abandoned: an uncommitted record is redelivered, an unrecorded send
    expires into 'unknown'.
    """
    stopped = server.stop(grace)
    if workers is not None and not workers.join(grace):
        logger.warning(
            "the background work did not stop in time, leaving it (an uncommitted record is redelivered,"
            " a send without a recorded result becomes 'unknown')"
        )
    stopped.wait()
    logger.info("EmailService stopped")
    telemetry.shutdown()


class MailboxWorkers:
    """Gets the mailbox ready (retrying while the database is away) and then starts what needs it.

    The gRPC server is already up while this runs: SendOrderConfirmation needs no database.
    """

    def __init__(self, store, workers, stop_event: threading.Event, backoff=PREPARE_BACKOFF_SECONDS):
        self._store, self._workers, self._stop = store, [w for w in workers if w is not None], stop_event
        self._backoff = backoff
        self._thread: threading.Thread | None = None
        self.failed = False  # True: the mailbox can never become ready, the process has to exit with an error

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, name="mailbox-workers", daemon=True)
        self._thread.start()

    def _run(self) -> None:
        try:
            if not self._prepare():
                return
        except SchemaError as err:
            logger.error("the mailbox database cannot be used", extra={"error": str(err)})
            self.failed = True
            self._stop.set()
            return
        for worker in self._workers:
            if not self._stop.is_set():
                worker.start()

    def _prepare(self) -> bool:
        if self._store.ready:
            return True
        backoff = Backoff(*self._backoff)
        while not self._stop.is_set():
            try:
                version = self._store.prepare()
                logger.info(f"mailbox ready, database schema version {version}")
                return True
            except MailboxError as err:
                delay = backoff.next()
                logger.error(
                    f"the mailbox database is not usable yet, retrying in {delay:.0f}s", extra={"error": str(err)}
                )
                self._stop.wait(delay)
        return False

    def join(self, timeout: float) -> bool:
        """Wait for everything to finish, all within `timeout` seconds. True when nothing is left running."""
        deadline = time.monotonic() + timeout
        if self._thread is not None:
            self._thread.join(timeout)
            if self._thread.is_alive():
                return False
        done = [worker.join(max(deadline - time.monotonic(), 0)) for worker in self._workers]
        return all(done)


def create_server(store: MailboxStore) -> grpc.Server:
    """The gRPC server with every service on one port: EmailService, MailboxService and Health (not bound yet)."""
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=10))
    email_pb2_grpc.add_EmailServiceServicer_to_server(EmailServiceServicer(), server)
    mailbox_pb2_grpc.add_MailboxServiceServicer_to_server(MailboxServicer(store), server)
    health_pb2_grpc.add_HealthServicer_to_server(HealthServicer(lambda: store.ready), server)
    enable_reflection(server)
    return server


def enable_reflection(server) -> None:
    """gRPC server reflection (CODE-02), so grpcurl works without the .proto files."""
    names = (
        email_pb2.DESCRIPTOR.services_by_name["EmailService"].full_name,
        mailbox_pb2.DESCRIPTOR.services_by_name["MailboxService"].full_name,
        health_pb2.DESCRIPTOR.services_by_name["Health"].full_name,
        reflection.SERVICE_NAME,
    )
    reflection.enable_server_reflection(names, server)


def kafka_brokers(environ=os.environ) -> list[str]:
    """KAFKA_BROKERS is a comma separated list; empty or unset means Kafka is off."""
    return [b.strip() for b in environ.get("KAFKA_BROKERS", "").split(",") if b.strip()]


def open_store(url: str, kafka_on: bool):
    """The mailbox for DATABASE_URL (not connected yet). Without a URL: an error with Kafka on (the consumer could not
    store anything), else an always empty mailbox. Raises ConfigError."""
    url = url.strip()
    if url:
        return MailboxStore(url)
    if kafka_on:
        raise ConfigError("DATABASE_URL is required when KAFKA_BROKERS is set")
    logger.info("DATABASE_URL is empty: there is no mailbox, nothing is stored")
    return NoMailbox()


def main() -> int:
    port = os.environ.get("PORT", "8080")
    brokers = kafka_brokers()
    topic = None
    try:
        if brokers:
            topic = topic_name(os.environ.get("KAFKA_TOPIC_PREFIX"))
            security = kafka_settings.client_options(os.environ)
        store = open_store(os.environ.get("DATABASE_URL", ""), kafka_on=bool(brokers))
        ses = ses_sender.settings_from_env(os.environ)
        if ses is not None and isinstance(store, NoMailbox):
            raise ConfigError("SES_SENDING_ENABLED=true needs DATABASE_URL (the record of what was sent)")
    except ValueError as err:
        logger.error("invalid configuration", extra={"error": str(err)})
        return 1
    stop_event = threading.Event()
    install_signal_handlers(stop_event)

    server = create_server(store)
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    logger.info(
        "starting",
        extra={
            "fields": {
                "commit": telemetry.service_commit(os.environ),
                "port": port,
                "telemetry": telemetry.describe(),
            }
        },
    )

    consumer = None
    if brokers:
        group = os.environ.get("KAFKA_CONSUMER_GROUP") or "email-service"
        consumer = OrdersPlacedConsumer(
            brokers, group, store, stop_event, topic=topic, security=security, send_to=ses.allows if ses else None
        )
        consumer.register_metrics(telemetry.meter)
        if ignored := kafka_settings.ignored_variables(os.environ):
            logger.warning(f"set but not used with this KAFKA_SECURITY_PROTOCOL: {', '.join(ignored)}")
        protocol = kafka_settings.security_protocol(os.environ)
        logger.info(f"consuming {topic} from {','.join(brokers)} as group {group} ({protocol})")
    else:
        logger.info("KAFKA_BROKERS is empty: the orders.placed consumer is off")
    sender = None
    if ses is not None:
        sender = ses_sender.SesSender(ses, store, stop_event)
        sender.register_metrics(telemetry.meter)
        logger.info(f"SES sending is on (region {ses.region}, {len(ses.allowed)} allowed recipients)")
        if not ses.allowed:
            logger.warning("SES_ALLOWED_RECIPIENTS is empty: nothing will be sent")
        if consumer is None:
            logger.warning("KAFKA_BROKERS is empty: no new mails are queued for sending")
    elif ses_sender.ignored_value(os.environ):
        logger.warning("SES_SENDING_ENABLED is neither true nor false: sending stays off")
    workers = MailboxWorkers(store, [consumer, sender], stop_event)
    workers.start()  # waits for the database, then starts the consumer and the sender

    stop_event.wait()
    shutdown(server, workers)
    store.close(timeout=STORE_CLOSE_SECONDS)
    return 1 if workers.failed else 0


if __name__ == "__main__":
    code = main()
    # Everything is flushed and stopped by now. Leave without interpreter finalization: with the OTLP exporter and
    # the Pyroscope profiler both pointed at a collector that does not answer, finalization blocks until SIGKILL.
    logging.shutdown()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)
