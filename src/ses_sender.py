"""Sending the stored confirmation mails through Amazon SES (API v2). Off unless SES_SENDING_ENABLED=true.

How a mail gets out, and why it gets out once:

1. The consumer stores a new mail and, when the recipient is on SES_ALLOWED_RECIPIENTS, a 'pending' row in email_sends
   in the same transaction (mailbox_store.add). A redelivered event stores nothing, so it queues nothing.
2. One sender thread per replica claims a due row ('pending' -> 'sending', FOR UPDATE SKIP LOCKED), calls SES exactly
   once (the SDK's own retries are off) and records the result.
3. SES certainly did not take the mail (no connection, no credentials, 4xx, 503): 'pending' again, later.
   SES may have taken it (no answer in time, connection lost, other 5xx): 'unknown', never sent again automatically.
   A claim without a result (the process died) becomes 'unknown' too.

SES has no idempotency key, so "at most once" is the choice: a confirmation can be missing (and is then visible as
'unknown' or 'failed' in email_sends, with an error log line), it is not sent twice by this service.

The stored mail is kept in every case, and the Kafka offset does not depend on SES at all.
Credentials come from the AWS default chain (in the cluster: the pod's IRSA role).
"""

import logging
import threading
import time
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass

from consumer import Backoff
from mailbox_store import ConfigError, MailboxError, PendingSend
from redaction import redact_addresses

logger = logging.getLogger("email-service")

SES_CONNECT_TIMEOUT_SECONDS = 2.0
SES_READ_TIMEOUT_SECONDS = 5.0
PACE_SECONDS = 1.0  # at least this long between two calls of one replica (the SES sandbox allows 1 mail per second)
IDLE_SECONDS = 2.0  # how often an idle sender looks for work
RETRY_FIRST_SECONDS = 30.0  # a refused send is tried again after 30 s, 60 s, ... at most an hour apart
RETRY_MAX_SECONDS = 3600.0
MAX_ATTEMPTS = 30  # about a day of retries, then 'failed'
CLAIM_EXPIRY_SECONDS = 300.0  # far longer than a call can take: such a claim belongs to a sender that died
EXPIRY_CHECK_SECONDS = 30.0
ERROR_BACKOFF_SECONDS = (1.0, 30.0)  # the database or the credentials are not usable

SENT, RETRY, FAILED, UNKNOWN, BLOCKED = "sent", "retry", "failed", "unknown", "blocked"
OUTCOMES = (SENT, RETRY, FAILED, UNKNOWN, BLOCKED)


@dataclass(frozen=True)
class SesSettings:
    allowed: frozenset[str]  # lower case
    from_address: str
    region: str

    def allows(self, address: str) -> bool:
        return address.lower() in self.allowed


def settings_from_env(env: Mapping[str, str]) -> SesSettings | None:
    """None while sending is off (the default). Raises ConfigError, never quoting an address."""
    if env.get("SES_SENDING_ENABLED", "").strip().lower() != "true":
        return None
    sender = env.get("SES_FROM_ADDRESS", "").strip()
    if "@" not in sender:
        raise ConfigError("SES_SENDING_ENABLED=true needs SES_FROM_ADDRESS (a verified SES identity)")
    region = env.get("AWS_REGION", "").strip() or env.get("AWS_DEFAULT_REGION", "").strip()
    if not region:
        raise ConfigError("SES_SENDING_ENABLED=true needs AWS_REGION")
    entries = [e.strip() for e in env.get("SES_ALLOWED_RECIPIENTS", "").split(",") if e.strip()]
    bad = [n for n, e in enumerate(entries, 1) if e.count("@") != 1 or any(c.isspace() or c in "<>;*" for c in e)]
    if bad:
        raise ConfigError(
            f"SES_ALLOWED_RECIPIENTS entry {', '.join(map(str, bad))} is not a plain address"
            " (a comma separated list of full addresses; no wildcards, no display names)"
        )
    return SesSettings(frozenset(e.lower() for e in entries), sender, region)


def ignored_value(env: Mapping[str, str]) -> bool:
    """True for a switch that is set to something other than true/false: sending stays off, worth a warning."""
    return env.get("SES_SENDING_ENABLED", "").strip().lower() not in ("", "true", "false")


def _aws():
    """botocore's exception classes. Imported on use: with sending off the process never loads the AWS SDK."""
    from botocore import exceptions

    return exceptions


def aws_client(settings: SesSettings) -> tuple[object, Callable[[], None]]:
    """(SES v2 client, a function that makes sure there are usable credentials)."""
    import boto3
    import botocore.session
    from botocore.config import Config

    session = botocore.session.get_session()
    # the default config also covers the STS client that exchanges the pod's web identity token for credentials
    session.set_default_client_config(
        Config(
            connect_timeout=SES_CONNECT_TIMEOUT_SECONDS,
            read_timeout=SES_READ_TIMEOUT_SECONDS,
            retries={"total_max_attempts": 1, "mode": "standard"},  # a retry after a lost answer would send twice
        )
    )
    client = boto3.Session(botocore_session=session, region_name=settings.region).client("sesv2")

    def ensure_credentials() -> None:
        credentials = session.get_credentials()
        if credentials is None:
            raise _aws().NoCredentialsError()
        credentials.get_frozen_credentials()  # refreshes them when they are about to expire

    return client, ensure_credentials


def describe_error(err: BaseException) -> str:
    """One short line without e-mail addresses (SES quotes them in some refusals)."""
    if isinstance(err, _aws().ClientError):
        status = err.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
        detail = err.response.get("Error", {})
        text = f"{detail.get('Code', 'ClientError')} (HTTP {status}): {detail.get('Message', '')}"
    else:
        text = f"{type(err).__name__}: {err}"
    return redact_addresses(" ".join(text.split()))[:300]


def classify(err: BaseException) -> str:
    """RETRY: SES certainly did not take the mail. FAILED: it can never be sent as it is. UNKNOWN: it may have."""
    aws = _aws()
    if isinstance(err, aws.SSLError):
        return UNKNOWN  # raised for a failed handshake and for a connection that broke later
    nothing_reached_ses = (
        aws.EndpointConnectionError,
        aws.ConnectTimeoutError,
        aws.ProxyConnectionError,
        aws.NoCredentialsError,
        aws.PartialCredentialsError,
        aws.CredentialRetrievalError,
        aws.TokenRetrievalError,
        aws.SSOError,
        aws.NoRegionError,
    )
    if isinstance(err, nothing_reached_ses):
        return RETRY
    if isinstance(err, aws.ParamValidationError):
        return FAILED  # refused by the SDK before anything was sent
    if isinstance(err, aws.ClientError):
        status = err.response.get("ResponseMetadata", {}).get("HTTPStatusCode", 0)
        return RETRY if 400 <= status < 500 or status == 503 else UNKNOWN
    return UNKNOWN


def retry_delay(attempts: int) -> float:
    return min(RETRY_FIRST_SECONDS * 2 ** min(attempts - 1, 20), RETRY_MAX_SECONDS)


class SesSender:
    def __init__(
        self,
        settings: SesSettings,
        store,
        stop_event: threading.Event,
        client_factory=aws_client,
        pace: float = PACE_SECONDS,
        idle: float = IDLE_SECONDS,
        error_backoff: tuple[float, float] = ERROR_BACKOFF_SECONDS,
        monotonic: Callable[[], float] = time.monotonic,
    ):
        self.settings, self.store, self.stop_event = settings, store, stop_event
        self._factory, self._pace, self._idle, self._error_backoff = client_factory, pace, idle, error_backoff
        self._monotonic = monotonic
        self._client = None
        self._ensure_credentials: Callable[[], None] = lambda: None
        self._orphans: list[str] = []  # claim tokens under which nothing was sent and that still need releasing
        self._next_expiry_check = 0.0
        self._thread: threading.Thread | None = None
        self._outcomes = None

    def register_metrics(self, meter) -> None:
        """email_ses_sends_total{outcome}: sent, retry, failed, unknown, blocked; all start at 0."""
        self._outcomes = meter.create_counter("email_ses_sends_total", description="SES send attempts, by outcome")
        for outcome in OUTCOMES:
            self._outcomes.add(0, {"outcome": outcome})

    def start(self) -> None:
        self._thread = threading.Thread(target=self.run, name="ses-sender", daemon=True)
        self._thread.start()

    def join(self, timeout: float | None = None) -> bool:
        """Wait for the thread to finish; True when it is gone."""
        if self._thread is None:
            return True
        self._thread.join(timeout)
        return not self._thread.is_alive()

    def run(self) -> None:
        backoff = Backoff(*self._error_backoff)
        while not self.stop_event.is_set():
            try:
                self._connect()
                self._expire_dead_claims()
                self._ensure_credentials()  # before a claim: without credentials there is nothing to try
                wait = self._pace if self.step() else self._idle
                backoff.reset()
            except Exception as err:  # database or credentials unusable, ...: the thread must live
                wait = backoff.next()
                what = "database" if isinstance(err, MailboxError) else "AWS client or credentials"
                logger.error(f"cannot send mail right now ({what}), retrying in {wait:.0f}s",
                             extra={"error": describe_error(err)})  # fmt: skip
            self.stop_event.wait(wait)
        try:
            self._release_orphans()
        except MailboxError:
            pass  # the claim expires into 'unknown'
        logger.info("SES sender stopped")

    def _connect(self) -> None:
        if self._client is None:
            self._client, self._ensure_credentials = self._factory(self.settings)

    def _expire_dead_claims(self) -> None:
        if self._monotonic() < self._next_expiry_check:
            return
        for order_id in self.store.expire_sends(CLAIM_EXPIRY_SECONDS):
            self._count(UNKNOWN)
            logger.error(
                f"the confirmation for order={order_id} may or may not have been sent (no result was recorded)"
            )
        self._next_expiry_check = self._monotonic() + EXPIRY_CHECK_SECONDS

    def _release_orphans(self) -> None:
        while self._orphans:
            self.store.release_send(self._orphans[-1])
            self._orphans.pop()

    def step(self) -> bool:
        """Handle at most one due send. True when SES was called. Raises MailboxError."""
        self._connect()
        self._release_orphans()
        token = uuid.uuid4().hex
        try:
            send = self.store.claim_send(token)
        except MailboxError:
            self._orphans.append(token)  # the claim may have been committed although the answer got lost
            raise
        if send is None:
            return False
        if self.stop_event.is_set():  # shutting down: do not start a call
            self._orphans.append(token)
            self._release_orphans()
            return False
        if not self.settings.allows(send.to_addr):  # the allowlist was narrowed after the mail was queued
            logger.warning(f"the confirmation for order={send.order_id} is not sent: recipient not on the allowlist")
            self._count(BLOCKED)
            self._record(send, BLOCKED, error="recipient is not on SES_ALLOWED_RECIPIENTS")
            return False
        self._send(send)
        return True

    def _send(self, send: PendingSend) -> None:
        try:
            response = self._client.send_email(
                FromEmailAddress=self.settings.from_address,
                Destination={"ToAddresses": [send.to_addr]},
                Content={
                    "Simple": {
                        "Subject": {"Data": send.subject, "Charset": "UTF-8"},
                        "Body": {
                            "Html": {"Data": send.html_body, "Charset": "UTF-8"},
                            "Text": {"Data": send.text_body, "Charset": "UTF-8"},
                        },
                    }
                },
            )
        except Exception as err:
            self._failed(send, classify(err), describe_error(err))
            return
        message_id = str(response.get("MessageId", ""))
        self._count(SENT)
        logger.info(
            f"confirmation for order={send.order_id} accepted by SES",
            extra={"fields": {"ses_message_id": message_id}},
        )
        self._record(send, SENT, message_id=message_id)

    def _failed(self, send: PendingSend, outcome: str, error: str) -> None:
        if outcome == RETRY and send.attempts >= MAX_ATTEMPTS:
            outcome = FAILED
        self._count(outcome)
        who = f"the confirmation for order={send.order_id}"
        if outcome == RETRY:
            delay = retry_delay(send.attempts)
            logger.warning(f"{who} was not sent (attempt {send.attempts}), next try in {delay:.0f}s",
                           extra={"error": error})  # fmt: skip
            self._record(send, "pending", error=error, retry_in=delay)
        elif outcome == FAILED:
            logger.error(f"{who} was not sent and will not be tried again", extra={"error": error})
            self._record(send, FAILED, error=error)
        else:
            logger.error(f"{who} may or may not have been sent; it is not sent again", extra={"error": error})
            self._record(send, UNKNOWN, error=error)

    def _record(self, send: PendingSend, state: str, **details) -> None:
        """Write the result, for as long as the database is away; at shutdown one last try."""
        backoff = Backoff(*self._error_backoff)
        last_try = False
        while True:
            try:
                if not self.store.finish_send(send, state, **details):
                    logger.error(f"result '{state}' for order={send.order_id} not recorded: the claim is gone")
                return
            except MailboxError as err:
                if last_try:
                    # the row stays 'sending' and expires into 'unknown': never sent twice
                    logger.error(
                        f"stopping: result '{state}' for order={send.order_id} could not be recorded",
                        extra={"error": str(err), "fields": {"ses_message_id": details.get("message_id") or ""}},
                    )
                    return
                delay = backoff.next()
                logger.error(
                    f"recording '{state}' for order={send.order_id} failed, retrying in {delay:.0f}s",
                    extra={"error": str(err)},
                )
                last_try = self.stop_event.wait(delay)

    def _count(self, outcome: str) -> None:
        if self._outcomes is not None:
            self._outcomes.add(1, {"outcome": outcome})
