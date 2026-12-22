"""Everything on stdout is one JSON object per line, nothing on stderr, no addresses or passwords in it, and
OTEL_LOGS_EXPORTER=none stops only the log push. The process tests run the real modules in a subprocess."""

import io
import json
import logging
import signal
import socket
import subprocess
import sys
import threading
import time
from concurrent import futures

import pytest

import logsetup
from redaction import redact
from tests.test_lifecycle import _clean_env, _free_port, app_dir  # noqa: F401  (app_dir is a fixture)


@pytest.mark.parametrize(
    "text, expected",
    [
        ("mail jane.doe+x@mail.example.co.uk bounced", "mail [email] bounced"),
        ("GET /p?e=jane%40example.com 404", "GET /p?e=[email] 404"),
        ("postgres://email:s3cret@email-db:5432/email", "postgres://email:[redacted]@email-db:5432/email"),
        ("postgres://email:s3cret@db.prod.internal/email", "postgres://email:[redacted]@db.prod.internal/email"),
        ("password=s3cret host=db", "password=[redacted] host=db"),
        ("sasl_plain_password='s3 cret', x", "sasl_plain_password=[redacted], x"),
        ("order=ORD-1 orders.placed[0]@42 kafka:9092", "order=ORD-1 orders.placed[0]@42 kafka:9092"),
        ("KAFKA_SASL_PASSWORD must be set with SASL_SSL", "KAFKA_SASL_PASSWORD must be set with SASL_SSL"),
    ],
)
def test_redact(text, expected):
    assert redact(text) == expected and redact(expected) == expected


def _logger(name):
    stream, seen = io.StringIO(), []
    logger = logging.getLogger(name)
    logger.handlers, logger.filters, logger.propagate = [], [logsetup.RedactingFilter()], False

    class Pushed(logging.Handler):  # stands for the OTLP handler: it reads the record, not the formatted line
        def emit(self, record):
            seen.append(record)

    logger.addHandler(logsetup.make_handler("email-service", "t", stream))
    logger.addHandler(Pushed())
    logger.setLevel(logging.INFO)
    return logger, stream, seen


def test_every_handler_gets_the_redacted_record_with_the_traceback_as_a_string():
    logger, stream, seen = _logger("redaction-test")
    try:
        raise ValueError("no such user jane@example.com")
    except ValueError:
        logger.exception("lookup for %s failed", "jane@example.com", extra={"fields": {"who": "jane@example.com"}})
    [line] = stream.getvalue().splitlines()
    entry = json.loads(line)
    assert entry["message"] == "lookup for [email] failed" and entry["who"] == "[email]"
    assert entry["error"] == "ValueError: no such user [email]"
    assert "Traceback" in entry["stack"] and "test_logging.py" in entry["stack"]
    [record] = seen
    assert record.exc_info is None and record.getMessage() == "lookup for [email] failed"
    assert "jane@" not in line + repr(record.__dict__)


def test_a_long_traceback_keeps_its_end_and_stays_below_the_line_limit_of_the_runtime():
    logger, stream, _ = _logger("long-test")
    try:
        raise ValueError("x" * 20000 + " the end")
    except ValueError:
        logger.error("failed", exc_info=True, extra={"error": "short"})
    [line] = stream.getvalue().splitlines()
    assert len(line.encode()) < 16000 and json.loads(line)["stack"].rstrip().endswith("the end")


def test_arguments_that_do_not_fit_still_give_one_line():
    logger, stream, _ = _logger("bad-args-test")
    logger.info("%d mails", "many")
    assert json.loads(stream.getvalue())["message"] == "%d mails"


def test_repeats_that_differ_only_in_a_duration_are_one_message():
    flt = logsetup.RepeatFilter(clock=lambda: 0.0)

    def record(text):
        return logging.LogRecord("opentelemetry.exporter", logging.WARNING, "f.py", 1, text, None, None)

    assert flt.filter(record("exporting metrics to alloy:4317, retrying in 0.86s."))
    assert not flt.filter(record("exporting metrics to alloy:4317, retrying in 1.93s."))
    assert flt.filter(record("exporting traces to alloy:4317, retrying in 1.93s."))


_NOISY = """
import logging, sys, threading, warnings
sys.path.insert(0, "src")
import server
exporter = logging.getLogger("opentelemetry.exporter.otlp.proto.grpc.exporter")
exporter.warning("Transient error encountered while exporting metrics to alloy:4317, retrying in 0.86s.")
exporter.warning("Transient error encountered while exporting metrics to alloy:4317, retrying in 1.99s.")
logging.getLogger("some.library").info("library chatter")
logging.getLogger("botocore.endpoint").debug("body with jane@example.com")
logging.getLogger("some.library").error("two\\nlines about jane@example.com")
warnings.warn("old api")

def boom():
    raise RuntimeError("boom for jane@example.com")

thread = threading.Thread(target=boom, name="worker")
thread.start()
thread.join()

class Broken:
    def __del__(self):
        raise KeyError("in __del__")

Broken()
raise SystemError("last words")
"""


def test_library_lines_warnings_and_uncaught_exceptions_are_json_on_stdout(app_dir):  # noqa: F811
    proc = subprocess.run(
        [sys.executable, "-c", _NOISY],
        cwd=app_dir,
        env=_clean_env(PYTHONUNBUFFERED="1", LOG_LEVEL="debug"),
        capture_output=True,
        text=True,
        timeout=60,
    )
    assert proc.returncode == 1 and proc.stderr == ""
    lines = [json.loads(line) for line in proc.stdout.splitlines()]
    messages = [entry["message"] for entry in lines]
    assert sum("Transient error" in m for m in messages) == 1
    assert not any("chatter" in m or "body with" in m for m in messages)
    assert "two\nlines about [email]" in messages
    assert any("old api" in m for m in messages)
    thread = next(e for e in lines if e["message"] == "uncaught exception in thread worker")
    assert thread["error"] == "RuntimeError: boom for [email]" and "in boom" in thread["stack"]
    assert any(e["message"] == "unraisable exception" and "in __del__" in e["stack"] for e in lines)
    assert lines[-1]["message"] == "uncaught exception" and "SystemError: last words" in lines[-1]["stack"]
    assert all(e["service"] == "email-service" and e["severity"] in ("warning", "error") for e in lines)
    assert "jane@" not in proc.stdout


def test_a_taken_port_is_reported_in_json_only(app_dir):  # noqa: F811
    with socket.socket(socket.AF_INET6) as taken:
        taken.bind(("::", 0))
        taken.listen()
        proc = subprocess.run(
            [sys.executable, "src/server.py"],
            cwd=app_dir,
            env=_clean_env(PORT=str(taken.getsockname()[1]), PYTHONUNBUFFERED="1"),
            capture_output=True,
            text=True,
            timeout=60,
        )
    assert proc.returncode != 0 and proc.stderr == ""
    lines = [json.loads(line) for line in proc.stdout.splitlines()]
    assert lines[-1]["severity"] == "error" and "bind" in lines[-1]["error"].lower()


# -- what is pushed over OTLP ----------------------------------------------------


class Collector:
    """A stand-in OTLP/gRPC receiver that counts the export requests per signal."""

    def __init__(self):
        import grpc
        from opentelemetry.proto.collector.logs.v1 import logs_service_pb2 as logs_pb2
        from opentelemetry.proto.collector.logs.v1 import logs_service_pb2_grpc as logs_grpc
        from opentelemetry.proto.collector.metrics.v1 import metrics_service_pb2 as metrics_pb2
        from opentelemetry.proto.collector.metrics.v1 import metrics_service_pb2_grpc as metrics_grpc
        from opentelemetry.proto.collector.trace.v1 import trace_service_pb2 as trace_pb2
        from opentelemetry.proto.collector.trace.v1 import trace_service_pb2_grpc as trace_grpc

        self.requests = {"traces": [], "metrics": [], "logs": []}
        collector = self

        def service(base, signal_name, response):
            def export(_self, request, _context):
                collector.requests[signal_name].append(request)
                return response()

            return type("Receiver", (base,), {"Export": export})()

        self.server = grpc.server(futures.ThreadPoolExecutor(max_workers=4))
        trace_grpc.add_TraceServiceServicer_to_server(
            service(trace_grpc.TraceServiceServicer, "traces", trace_pb2.ExportTraceServiceResponse), self.server
        )
        metrics_grpc.add_MetricsServiceServicer_to_server(
            service(metrics_grpc.MetricsServiceServicer, "metrics", metrics_pb2.ExportMetricsServiceResponse),
            self.server,
        )
        logs_grpc.add_LogsServiceServicer_to_server(
            service(logs_grpc.LogsServiceServicer, "logs", logs_pb2.ExportLogsServiceResponse), self.server
        )
        self.port = self.server.add_insecure_port("127.0.0.1:0")
        self.server.start()

    def close(self):
        self.server.stop(None)


def run_until_ready_then_stop(app_dir, ready, **env):  # noqa: F811
    """Start the real server, call its health check, wait for `ready()`, SIGTERM it; returns (code, stdout, stderr)."""
    import grpc
    from grpc_health.v1 import health_pb2, health_pb2_grpc

    port = _free_port()
    proc = subprocess.Popen(
        [sys.executable, "src/server.py"],
        cwd=app_dir,
        env=_clean_env(PORT=str(port), PYTHONUNBUFFERED="1", **env),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        with grpc.insecure_channel(f"127.0.0.1:{port}") as channel:
            grpc.channel_ready_future(channel).result(timeout=60)
            health_pb2_grpc.HealthStub(channel).Check(health_pb2.HealthCheckRequest(), timeout=10)
        deadline, pause = time.monotonic() + 60, threading.Event()
        while not ready():
            assert time.monotonic() < deadline, "timed out"
            pause.wait(0.05)
        proc.send_signal(signal.SIGTERM)
        stdout, stderr = proc.communicate(timeout=30)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.communicate()
    return proc.returncode, stdout, stderr


@pytest.mark.parametrize("switch, pushed", [(None, True), ("otlp", True), ("none", False), (" None ", False)])
def test_the_log_switch_stops_only_the_log_push(app_dir, switch, pushed):  # noqa: F811
    collector = Collector()
    env = {"OTEL_EXPORTER_OTLP_ENDPOINT": f"http://127.0.0.1:{collector.port}", "OTEL_METRIC_EXPORT_INTERVAL": "200"}
    if switch is not None:
        env["OTEL_LOGS_EXPORTER"] = switch
    try:
        code, stdout, stderr = run_until_ready_then_stop(app_dir, lambda: collector.requests["metrics"], **env)
    finally:
        collector.close()
    assert code == 0 and stderr == ""
    assert collector.requests["traces"] and collector.requests["metrics"]
    assert bool(collector.requests["logs"]) is pushed
    starting = next(e for e in map(json.loads, stdout.splitlines()) if e["message"] == "starting")
    assert ("logs on stdout only" in starting["telemetry"]) is (not pushed)
    if pushed:
        bodies = [
            record.body.string_value
            for request in collector.requests["logs"]
            for resource in request.resource_logs
            for scope in resource.scope_logs
            for record in scope.log_records
        ]
        assert "starting" in bodies


def test_a_collector_that_refuses_connections_leaves_only_json_on_stdout(app_dir):  # noqa: F811
    nobody = f"http://127.0.0.1:{_free_port()}"
    started = time.monotonic()
    code, stdout, stderr = run_until_ready_then_stop(
        app_dir,
        lambda: time.monotonic() - started > 8,  # long enough for several export attempts and profile uploads
        OTEL_EXPORTER_OTLP_ENDPOINT=nobody,
        OTEL_METRIC_EXPORT_INTERVAL="500",
        PYROSCOPE_ADDR=nobody,
    )
    assert code == 0 and stderr == "", stderr
    lines = [json.loads(line) for line in stdout.splitlines()]
    assert any("export" in e["message"].lower() for e in lines)  # the failures are visible
    assert len(lines) < 40
