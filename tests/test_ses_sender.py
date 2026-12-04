"""SES sending with fake clients and a local fake endpoint. Nothing here talks to AWS.

The tests that take `sends` run against the in-memory mailbox and, with Postgres, against the real store."""

import json
import logging
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from botocore import exceptions as aws

import ses_sender
from consumer import DUPLICATE, STORED, Position, handle_message
from mailbox_store import ConfigError, MailboxError, MailboxStore
from ses_sender import SesSender, SesSettings, classify, retry_delay, settings_from_env
from tests.conftest import make_event
from tests.fakes import FakeMailbox
from tests.test_lifecycle import _clean_env, _free_port, app_dir  # noqa: F401  (app_dir is a fixture)

ALLOWED = "someone@example.com"
SETTINGS = SesSettings(frozenset({ALLOWED}), "orders@everly.example", "eu-central-1")
ON = {
    "SES_SENDING_ENABLED": "true",
    "SES_ALLOWED_RECIPIENTS": " Someone@Example.com , other@example.com ",
    "SES_FROM_ADDRESS": "orders@everly.example",
    "AWS_REGION": "eu-central-1",
}


class Clock:
    def __init__(self):
        self.now = datetime(2026, 1, 1, tzinfo=UTC)

    def __call__(self):
        return self.now

    def advance(self, seconds):
        self.now += timedelta(seconds=seconds)


class FakeSes:
    """A boto3-like SES v2 client: records the calls and plays a script of exceptions (None = accept)."""

    def __init__(self, *script):
        self.script, self.calls, self._lock = list(script), [], threading.Lock()

    def send_email(self, **request):
        with self._lock:
            self.calls.append(request)
            outcome = self.script.pop(0) if self.script else None
            number = len(self.calls)
        if outcome is not None:
            raise outcome
        return {"MessageId": f"message-{number}"}


def refusal(status, code="Refused", message="no"):
    response = {"Error": {"Code": code, "Message": message}, "ResponseMetadata": {"HTTPStatusCode": status}}
    return aws.ClientError(response, "SendEmail")


def make_sender(store, client, settings=SETTINGS, stop=None, **kwargs):
    kwargs.setdefault("error_backoff", (0.01, 0.01))
    return SesSender(
        settings, store, stop or threading.Event(), client_factory=lambda s: (client, lambda: None), **kwargs
    )


def deliver(store, event, send_to=SETTINGS.allows, offset=0):
    return handle_message(store, Position("orders.placed", 0, offset), json.dumps(event).encode(), send_to)


@pytest.fixture
def clock():
    return Clock()


@pytest.fixture(params=["fake", "postgres"])
def sends(request, clock):
    """(store, clock)"""
    if request.param == "fake":
        yield FakeMailbox(clock), clock
        return
    store = MailboxStore(request.getfixturevalue("pg_url"), clock=clock)
    store.prepare()
    yield store, clock
    store.close()


# -- configuration -------------------------------------------------------------


@pytest.mark.parametrize("value", [None, "", "false", "1", "yes", "on"])
def test_sending_is_off_unless_the_switch_says_true(value):
    env = {**ON, "SES_SENDING_ENABLED": value} if value is not None else {}
    assert settings_from_env(env) is None
    assert ses_sender.ignored_value(env) is (value in ("1", "yes", "on"))


def test_settings_with_the_switch_on():
    settings = settings_from_env({**ON, "SES_SENDING_ENABLED": " TRUE "})
    assert settings.allowed == {"someone@example.com", "other@example.com"}
    assert settings.allows("SOMEONE@example.com") and not settings.allows("someone@example.com.evil.test")
    assert not settings.allows("a@x.test, someone@example.com")
    assert settings_from_env({**ON, "AWS_REGION": "", "AWS_DEFAULT_REGION": "eu-west-1"}).region == "eu-west-1"
    assert settings_from_env({**ON, "SES_ALLOWED_RECIPIENTS": ""}).allowed == frozenset()  # nobody


@pytest.mark.parametrize(
    "change, names",
    [
        ({"SES_FROM_ADDRESS": ""}, "SES_FROM_ADDRESS"),
        ({"AWS_REGION": ""}, "AWS_REGION"),
        ({"SES_ALLOWED_RECIPIENTS": "ok@example.com,*@example.com"}, "entry 2"),
        ({"SES_ALLOWED_RECIPIENTS": "Jane Doe <jane@example.com>"}, "entry 1"),
        ({"SES_ALLOWED_RECIPIENTS": "example.com"}, "entry 1"),
    ],
)
def test_incomplete_settings_are_refused_without_quoting_addresses(change, names):
    with pytest.raises(ConfigError, match=names) as err:
        settings_from_env({**ON, **change})
    assert "@example.com" not in str(err.value)


# -- queueing --------------------------------------------------------------------


def test_only_an_allowed_recipient_is_queued_and_the_mail_is_stored_either_way(sends):
    store, _ = sends
    allowed, other = (
        make_event(event_id="e-1", email="Someone@Example.com"),
        make_event(event_id="e-2", email="x@y.test"),
    )
    assert deliver(store, allowed) == deliver(store, other) == STORED
    assert store.count() == 2
    assert store.send_status("e-1").state == "pending" and store.send_status("e-2") is None


def test_with_sending_off_nothing_is_queued(sends):
    store, _ = sends
    deliver(store, make_event(event_id="e-1", email=ALLOWED), send_to=None)
    assert store.count() == 1 and store.send_status("e-1") is None
    # switched on later, a redelivery of the old event still queues nothing
    assert deliver(store, make_event(event_id="e-1", email=ALLOWED)) == DUPLICATE
    assert store.send_status("e-1") is None


# -- sending ---------------------------------------------------------------------


def test_a_mail_is_sent_once_however_often_the_event_arrives(sends):
    store, _ = sends
    client = FakeSes()
    sender = make_sender(store, client)
    event = make_event(event_id="e-1", email=ALLOWED)
    deliver(store, event)
    assert sender.step() is True
    assert deliver(store, event, offset=1) == DUPLICATE
    assert sender.step() is False
    assert len(client.calls) == 1
    request = client.calls[0]
    assert request["Destination"] == {"ToAddresses": [ALLOWED]}
    assert request["FromEmailAddress"] == "orders@everly.example"
    body = request["Content"]["Simple"]["Body"]
    assert "<" in body["Html"]["Data"] and body["Text"]["Data"] and event["order_id"] in body["Text"]["Data"]
    status = store.send_status("e-1")
    assert (status.state, status.attempts, status.ses_message_id) == ("sent", 1, "message-1")


@pytest.mark.parametrize(
    "error",
    [
        refusal(429, "TooManyRequestsException"),
        refusal(400, "MessageRejected"),
        refusal(503, "ServiceUnavailable"),
        aws.EndpointConnectionError(endpoint_url="https://email.test"),
        aws.ConnectTimeoutError(endpoint_url="https://email.test"),
        aws.NoCredentialsError(),
    ],
    ids=lambda e: type(e).__name__,
)
def test_a_send_that_certainly_did_not_happen_is_tried_again_later(sends, error):
    store, clock = sends
    client = FakeSes(error)
    sender = make_sender(store, client)
    deliver(store, make_event(event_id="e-1", email=ALLOWED))
    assert sender.step() is True
    status = store.send_status("e-1")
    assert status.state == "pending" and status.attempts == 1 and status.last_error
    assert status.next_attempt_at == clock.now + timedelta(seconds=30)
    assert sender.step() is False  # not due yet
    clock.advance(31)
    assert sender.step() is True
    assert store.send_status("e-1").state == "sent" and len(client.calls) == 2 and store.count() == 1


@pytest.mark.parametrize(
    "error",
    [
        aws.ReadTimeoutError(endpoint_url="https://email.test"),
        aws.ConnectionClosedError(endpoint_url="https://email.test"),
        aws.SSLError(endpoint_url="https://email.test", error="broken"),
        refusal(500, "InternalFailure"),
        RuntimeError("anything unforeseen"),
    ],
    ids=lambda e: type(e).__name__,
)
def test_a_send_that_may_have_happened_is_never_repeated(sends, error):
    store, clock = sends
    client = FakeSes(error)
    sender = make_sender(store, client)
    event = make_event(event_id="e-1", email=ALLOWED)
    deliver(store, event)
    sender.step()
    clock.advance(86400)
    deliver(store, event, offset=1)
    assert sender.step() is False
    assert store.send_status("e-1").state == "unknown" and len(client.calls) == 1 and store.count() == 1


def test_it_gives_up_after_the_last_attempt_and_keeps_the_mail(sends, monkeypatch):
    store, clock = sends
    monkeypatch.setattr(ses_sender, "MAX_ATTEMPTS", 3)
    client = FakeSes(*[refusal(400)] * 5)
    sender = make_sender(store, client)
    deliver(store, make_event(event_id="e-1", email=ALLOWED))
    for _ in range(5):
        sender.step()
        clock.advance(7200)
    assert store.send_status("e-1").state == "failed" and len(client.calls) == 3 and store.count() == 1


def test_a_request_the_sdk_refuses_fails_at_once(sends):
    store, _ = sends
    client = FakeSes(aws.ParamValidationError(report="bad"))
    deliver(store, make_event(event_id="e-1", email=ALLOWED))
    make_sender(store, client).step()
    assert store.send_status("e-1").state == "failed"


def test_the_retry_delay_doubles_up_to_an_hour():
    assert [retry_delay(n) for n in (1, 2, 3, 8, 30, 500)] == [30, 60, 120, 3600, 3600, 3600]


def test_a_claim_without_a_result_becomes_unknown_and_is_not_sent_again(sends):
    store, clock = sends
    deliver(store, make_event(event_id="e-1", email=ALLOWED))
    assert store.claim_send("a-replica-that-dies") is not None
    client = FakeSes()
    sender = make_sender(store, client)
    sender._expire_dead_claims()
    assert store.send_status("e-1").state == "sending"  # not expired yet
    clock.advance(ses_sender.CLAIM_EXPIRY_SECONDS + 1)
    sender._next_expiry_check = 0.0
    sender._expire_dead_claims()
    assert store.send_status("e-1").state == "unknown"
    assert sender.step() is False and client.calls == []


def test_a_late_success_replaces_unknown_but_a_late_failure_does_not(sends):
    store, clock = sends
    deliver(store, make_event(event_id="e-1", email=ALLOWED))
    claim = store.claim_send("slow-replica")
    clock.advance(ses_sender.CLAIM_EXPIRY_SECONDS + 1)
    assert store.expire_sends(ses_sender.CLAIM_EXPIRY_SECONDS) == [claim.order_id]
    assert store.finish_send(claim, "pending", error="late refusal") is False
    assert store.finish_send(claim, "sent", message_id="m") is True
    assert store.send_status("e-1").state == "sent"


def test_narrowing_the_allowlist_also_stops_mails_that_are_already_queued(sends):
    store, _ = sends
    deliver(store, make_event(event_id="e-1", email=ALLOWED))
    client = FakeSes()
    nobody = SesSettings(frozenset(), SETTINGS.from_address, SETTINGS.region)
    assert make_sender(store, client, settings=nobody).step() is False
    assert client.calls == [] and store.send_status("e-1").state == "blocked"


def test_a_sender_that_is_stopping_gives_the_claim_back(sends):
    store, _ = sends
    deliver(store, make_event(event_id="e-1", email=ALLOWED))
    stop, client = threading.Event(), FakeSes()
    stop.set()
    assert make_sender(store, client, stop=stop).step() is False
    status = store.send_status("e-1")
    assert (status.state, status.attempts, client.calls) == ("pending", 0, [])


class Flaky:
    """A store whose named methods fail `times` times, before or after doing their work."""

    def __init__(self, store, method, times=1, after=False):
        self.store, self.method, self.times, self.after = store, method, times, after

    def __getattr__(self, name):
        real = getattr(self.store, name)
        if name != self.method:
            return real

        def call(*args, **kwargs):
            if self.times <= 0:
                return real(*args, **kwargs)
            self.times -= 1
            if self.after:
                real(*args, **kwargs)  # done, but the answer is lost
            raise MailboxError("database away")

        return call


def test_a_claim_whose_answer_got_lost_is_given_back_and_sent_once(sends):
    store, _ = sends
    deliver(store, make_event(event_id="e-1", email=ALLOWED))
    client = FakeSes()
    sender = make_sender(Flaky(store, "claim_send", after=True), client)
    with pytest.raises(MailboxError):
        sender.step()
    assert client.calls == [] and store.send_status("e-1").state == "sending"
    assert sender.step() is True
    status = store.send_status("e-1")
    assert (status.state, status.attempts, len(client.calls)) == ("sent", 1, 1)


@pytest.mark.parametrize("after", [False, True])
def test_the_result_is_written_once_the_database_is_back(sends, after):
    store, _ = sends
    deliver(store, make_event(event_id="e-1", email=ALLOWED))
    client = FakeSes()
    assert make_sender(Flaky(store, "finish_send", times=2, after=after), client).step() is True
    assert store.send_status("e-1").state == "sent" and len(client.calls) == 1


def test_stopping_with_the_database_away_leaves_the_claim_to_expire(sends, caplog):
    store, _ = sends
    deliver(store, make_event(event_id="e-1", email=ALLOWED))
    stop, client = threading.Event(), FakeSes()

    class Stopping(FakeSes):
        def send_email(self, **request):
            stop.set()  # SIGTERM while the call is in flight
            return client.send_email(**request)

    sender = make_sender(Flaky(store, "finish_send", times=99), Stopping(), stop=stop)
    assert sender.step() is True
    assert store.send_status("e-1").state == "sending" and len(client.calls) == 1
    assert "could not be recorded" in caplog.text


def test_recipients_never_reach_the_log_or_the_error_column(sends, caplog):
    store, _ = sends
    caplog.set_level(logging.DEBUG, logger="email-service")
    quoting = refusal(400, "MessageRejected", f"Email address is not verified: {ALLOWED}, x%40y.test")
    sender = make_sender(store, FakeSes(quoting))
    deliver(store, make_event(event_id="e-1", email=ALLOWED))
    deliver(store, make_event(event_id="e-2", email="stranger@example.org"))
    sender.step()
    error = store.send_status("e-1").last_error
    assert "[email]" in error and "MessageRejected" in error
    logged = caplog.text + " ".join(str(getattr(r, "error", "")) for r in caplog.records)
    for secret in (ALLOWED, "stranger@example.org", "y.test"):
        assert secret not in logged and secret not in error


# -- the thread, several replicas ------------------------------------------------


def wait_until(condition, seconds=20):
    deadline = time.monotonic() + seconds
    pause = threading.Event()
    while not condition():
        assert time.monotonic() < deadline, "timed out"
        pause.wait(0.02)


def test_three_replicas_and_redelivered_events_send_each_mail_exactly_once(pg_url):
    stores = [MailboxStore(pg_url) for _ in range(3)]
    for store in stores:
        store.prepare()
    events = [make_event(event_id=f"e-{n}", order_id=f"ORD-{n}", email=ALLOWED) for n in range(30)]
    client, stop = FakeSes(), threading.Event()
    senders = [make_sender(store, client, stop=stop, pace=0, idle=0.02) for store in stores]
    consumers = [threading.Thread(target=lambda s=store: [deliver(s, event) for event in events]) for store in stores]
    try:
        for thread in consumers:
            thread.start()
        for sender in senders:
            sender.start()
        for thread in consumers:
            thread.join(30)
        wait_until(lambda: all(getattr(stores[0].send_status(e["event_id"]), "state", "") == "sent" for e in events))
    finally:
        stop.set()
        assert all(sender.join(10) for sender in senders)
        for store in stores:
            store.close()
    subjects = [call["Content"]["Simple"]["Subject"]["Data"] for call in client.calls]
    assert len(subjects) == 30 == len(set(subjects))


def test_the_thread_survives_missing_credentials_and_claims_nothing_without_them(store, caplog):
    deliver(store, make_event(event_id="e-1", email=ALLOWED))
    client, stop, ready = FakeSes(), threading.Event(), threading.Event()
    tries = []

    def ensure():
        if not ready.is_set():
            tries.append(store.send_status("e-1").attempts)
            raise aws.NoCredentialsError()

    sender = SesSender(
        SETTINGS, store, stop, client_factory=lambda s: (client, ensure), pace=0, idle=0.01, error_backoff=(0.01, 0.01)
    )
    sender.start()
    wait_until(lambda: len(tries) >= 3)
    assert client.calls == [] and set(tries) == {0}
    ready.set()
    wait_until(lambda: store.send_status("e-1").state == "sent")
    stop.set()
    assert sender.join(5)
    assert "AWS client or credentials" in caplog.text


# -- the real boto3 client against a local fake endpoint --------------------------


class Endpoint:
    """A local HTTP server standing in for SES v2. `mode`: accept, refuse or hang."""

    def __init__(self):
        self.mode, self.requests, self.release = "accept", [], threading.Event()
        endpoint = self

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self):
                body = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                endpoint.requests.append((self.path, self.headers.get("Authorization", ""), body))
                if endpoint.mode == "hang":
                    endpoint.release.wait(30)
                    return
                status = 200 if endpoint.mode == "accept" else int(endpoint.mode)
                answer = {"MessageId": "local-1"} if status == 200 else {"message": "no"}
                data = json.dumps(answer).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(data)))
                self.end_headers()
                self.wfile.write(data)

            def log_message(self, *_args):
                pass

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.release.set()
        self.server.shutdown()
        self.server.server_close()


@pytest.fixture
def endpoint(monkeypatch, tmp_path):
    server = Endpoint()
    # fake static credentials and no files of the developer's own AWS setup: nothing can reach the real AWS
    for name in ("AWS_PROFILE", "AWS_ROLE_ARN", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_SESSION_TOKEN"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setenv("AWS_CONFIG_FILE", str(tmp_path / "none"))
    monkeypatch.setenv("AWS_SHARED_CREDENTIALS_FILE", str(tmp_path / "none"))
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIDLOCALTEST")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "local-test-secret")
    monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")
    monkeypatch.setenv("AWS_ENDPOINT_URL_SESV2", server.url)
    yield server
    server.close()


def test_the_real_client_sends_one_signed_request(endpoint, store):
    deliver(store, make_event(event_id="e-1", email=ALLOWED))
    sender = make_sender(store, None)
    sender._factory = ses_sender.aws_client
    sender.step()
    assert store.send_status("e-1").ses_message_id == "local-1"
    [(path, authorization, body)] = endpoint.requests
    assert path == "/v2/email/outbound-emails" and "AKIDLOCALTEST" in authorization and "eu-central-1" in authorization
    assert body["Destination"]["ToAddresses"] == [ALLOWED]


@pytest.mark.parametrize("mode, state", [("500", "unknown"), ("503", "pending"), ("429", "pending")])
def test_the_real_client_never_retries_by_itself(endpoint, store, mode, state):
    endpoint.mode = mode
    deliver(store, make_event(event_id="e-1", email=ALLOWED))
    sender = make_sender(store, None)
    sender._factory = ses_sender.aws_client
    sender.step()
    assert len(endpoint.requests) == 1 and store.send_status("e-1").state == state


def test_the_real_client_gives_up_on_a_silent_endpoint(endpoint, store, monkeypatch):
    monkeypatch.setattr(ses_sender, "SES_READ_TIMEOUT_SECONDS", 0.5)
    endpoint.mode = "hang"
    deliver(store, make_event(event_id="e-1", email=ALLOWED))
    sender = make_sender(store, None)
    sender._factory = ses_sender.aws_client
    started = time.monotonic()
    sender.step()
    assert time.monotonic() - started < 10
    assert len(endpoint.requests) == 1 and store.send_status("e-1").state == "unknown"


def test_the_client_has_the_documented_limits(endpoint):
    client, ensure = ses_sender.aws_client(SETTINGS)
    ensure()
    config = client.meta.config
    assert (config.connect_timeout, config.read_timeout) == (2.0, 5.0)
    assert config.retries["total_max_attempts"] == 1


def test_without_any_credentials_the_check_fails(endpoint, monkeypatch):
    monkeypatch.delenv("AWS_ACCESS_KEY_ID")
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY")
    _, ensure = ses_sender.aws_client(SETTINGS)
    with pytest.raises(aws.NoCredentialsError):
        ensure()


def test_classification_of_a_credential_refusal_during_a_send():
    assert classify(refusal(403, "AccessDeniedException")) == "retry"
    assert classify(aws.CredentialRetrievalError(provider="x", error_msg="y")) == "retry"


# -- start-up ------------------------------------------------------------------


def test_with_sending_off_the_aws_sdk_is_not_loaded(app_dir):  # noqa: F811
    code = "import sys; sys.path.insert(0, 'src'); import server; print(sorted(m for m in sys.modules if 'boto' in m))"
    out = subprocess.run(
        [sys.executable, "-c", code], cwd=app_dir, env=_clean_env(), capture_output=True, text=True, timeout=60
    )
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip().splitlines()[-1] == "[]"


@pytest.mark.parametrize(
    "extra, names",
    [
        ({"DATABASE_URL": "postgres://u:p@127.0.0.1:1/d", "SES_FROM_ADDRESS": ""}, "SES_FROM_ADDRESS"),
        ({}, "DATABASE_URL"),
    ],
)
def test_a_half_configured_switch_stops_the_start(app_dir, extra, names):  # noqa: F811
    proc = subprocess.run(
        [sys.executable, "src/server.py"],
        cwd=app_dir,
        env=_clean_env(PORT=str(_free_port()), PYTHONUNBUFFERED="1", **{**ON, **extra}),
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 1
    last = json.loads(proc.stdout.splitlines()[-1])
    assert last["message"] == "invalid configuration" and names in last["error"]
    assert "@example.com" not in proc.stdout + proc.stderr
