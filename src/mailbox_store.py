"""Postgres mailbox: the mails the orders.placed consumer "sent". psycopg 3 with a small connection pool.

Idempotent by event_id (a UNIQUE column), so a redelivered or republished event stores nothing new, also when several
replicas share the database. TLS and everything else about the connection comes from DATABASE_URL.

Every operation is bounded, so that a slow, dead or silent database cannot hold a thread for ever:
- connecting: connect_timeout (5 s unless the URL says otherwise);
- waiting for a pooled connection plus running the statements: one budget per operation (a read 0.9 s, or less when the
  RPC has less time left; a write 5 s), enforced on the server with statement_timeout;
- and on the client: if the server or the network stops answering, the socket is shut down shortly after the budget.
"""

import contextlib
import os
import socket
import threading
import time
import uuid
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import psycopg
from psycopg.conninfo import conninfo_to_dict
from psycopg_pool import ConnectionPool

POOL_MIN_SIZE = 1
POOL_MAX_SIZE = 5  # per replica; the consumer uses one, the mailbox RPCs share the rest
CONNECT_TIMEOUT_SECONDS = 5
READ_TIMEOUT_SECONDS = 0.9  # a mailbox read; its callers give it 1 to 1.5 s
WRITE_TIMEOUT_SECONDS = 5.0
MIGRATION_TIMEOUT_SECONDS = 30.0  # including the wait for another replica that is migrating
CHECK_TIMEOUT_SECONDS = 0.5  # the liveness check of a pooled connection before it is handed out
CLIENT_MARGIN_SECONDS = 0.25  # the client gives up this long after the server should have
POOL_RECONNECT_SECONDS = 10.0  # after this long without a connection the pool starts over (no minutes long backoff)

# One key for pg_advisory_xact_lock: replicas that start together run the migrations one after the other.
MIGRATION_LOCK_KEY = 0x656D61696C  # "email"

# SQLSTATE classes that mean "this data can never be stored" (data exception, constraint violation, a limit of the
# server such as an index entry that is too long). Everything else may pass and is retried.
_PERMANENT_SQLSTATE_CLASSES = ("22", "23", "54")


class MailboxError(Exception):
    """The mailbox cannot be used right now (unreachable, timed out, ...). Retrying may help."""


class InvalidMail(Exception):
    """The database refuses this particular mail. Retrying cannot help."""


class ConfigError(ValueError):
    """DATABASE_URL cannot be used. The message never contains the URL or the password."""


class SchemaError(Exception):
    """The database schema cannot be brought to the version this code needs (never silently ignored)."""


# Forward-only migrations (CODE-08): (version, statements). The applied versions are rows of schema_migrations. All
# pending migrations run in ONE transaction under an advisory lock, so replicas that start together apply them once and
# a failed migration leaves nothing behind. Never edit a released migration: add the next number. While a rollout is in
# progress old and new replicas share the database, so a migration must keep the previous release working.
MIGRATIONS: tuple[tuple[int, tuple[str, ...]], ...] = (
    (
        1,
        (
            """CREATE TABLE emails (
    seq        bigint GENERATED ALWAYS AS IDENTITY,
    id         text PRIMARY KEY,
    event_id   text NOT NULL UNIQUE,
    order_id   text NOT NULL,
    to_addr    text NOT NULL,
    subject    text NOT NULL,
    html_body  text NOT NULL,
    text_body  text NOT NULL,
    created_at timestamptz NOT NULL
)""",
            "CREATE INDEX emails_order_id ON emails (order_id)",
        ),
    ),
    (
        # The record of what was handed to Amazon SES: one row per mail that is to be sent (see ses_sender.py). The
        # primary key on the event is what makes a redelivered event, on any replica, send nothing twice.
        2,
        (
            """CREATE TABLE email_sends (
    event_id        text PRIMARY KEY REFERENCES emails (event_id) ON DELETE CASCADE,
    state           text NOT NULL CHECK (state IN ('pending', 'sending', 'sent', 'failed', 'unknown', 'blocked')),
    attempts        integer NOT NULL DEFAULT 0,
    next_attempt_at timestamptz NOT NULL,
    claim_token     text,
    claimed_at      timestamptz,
    sent_at         timestamptz,
    ses_message_id  text,
    last_error      text,
    updated_at      timestamptz NOT NULL
)""",
            "CREATE INDEX email_sends_due ON email_sends (next_attempt_at) WHERE state = 'pending'",
            "CREATE INDEX email_sends_in_flight ON email_sends (claimed_at) WHERE state = 'sending'",
        ),
    ),
)


@dataclass(frozen=True)
class Mail:
    id: str
    order_id: str
    to_addr: str
    subject: str
    html_body: str
    text_body: str
    created_at: datetime  # timezone-aware UTC


@dataclass(frozen=True)
class PendingSend:
    """A claimed row of email_sends with the mail to send."""

    event_id: str
    token: str  # proves the claim when the result is written
    attempts: int  # this one included
    order_id: str
    to_addr: str
    subject: str
    html_body: str
    text_body: str


@dataclass(frozen=True)
class SendStatus:
    state: str
    attempts: int
    next_attempt_at: datetime
    ses_message_id: str | None
    last_error: str | None


def _now() -> datetime:
    return datetime.now(UTC)


def parse_url(url: str) -> dict:
    """The connection parameters of DATABASE_URL, or ConfigError."""
    try:
        params = conninfo_to_dict(url)
    except psycopg.Error:
        # libpq quotes the string it could not parse, password included: never pass its message on
        raise ConfigError("DATABASE_URL is not a valid Postgres connection string") from None
    if "@" in str(params.get("host", "")):
        raise ConfigError("DATABASE_URL has an '@' in the host: percent-encode special characters of the password")
    return params


def describe(err: BaseException, secrets: tuple[str, ...] = ()) -> str:
    """One line about a database error, without the DETAIL part (it can quote row values) and without the password."""
    state = getattr(err, "sqlstate", None)
    diag = getattr(err, "diag", None)
    text = (getattr(diag, "message_primary", None) if state else None) or str(err)
    text = " ".join(text.split())[:300]
    for secret in secrets:
        if secret:
            text = text.replace(secret, "xxxxx")
    return f"{type(err).__name__}{f' [{state}]' if state else ''}: {text}"


@contextlib.contextmanager
def client_deadline(conn: psycopg.Connection, seconds: float) -> Iterator[None]:
    """Shut the connection's socket down if the block runs longer than `seconds`.

    statement_timeout is enforced by the server; a server or network that stops answering enforces nothing. The blocked
    call then fails with an OperationalError and the pool throws the connection away."""
    sock = socket.socket(fileno=os.dup(conn.fileno()))

    def _abort():
        with contextlib.suppress(OSError):
            sock.shutdown(socket.SHUT_RDWR)

    timer = threading.Timer(seconds, _abort)
    timer.daemon = True
    timer.start()
    try:
        yield
    finally:
        timer.cancel()
        timer.join()
        sock.close()


def migrate(conn: psycopg.Connection, migrations=MIGRATIONS, timeout: float = MIGRATION_TIMEOUT_SECONDS) -> int:
    """Bring the database of `conn` (autocommit) to the newest version in `migrations`; returns the version it is at.

    A database NEWER than this code knows raises SchemaError (an older release must not run on a schema it does not
    understand); a failing migration is rolled back and re-raised."""
    latest = migrations[-1][0] if migrations else 0
    milliseconds = str(max(int(timeout * 1000), 1))
    with client_deadline(conn, timeout + CLIENT_MARGIN_SECONDS), conn.transaction():
        conn.execute(
            "SELECT set_config('lock_timeout', %s, true), set_config('statement_timeout', %s, true)",
            (milliseconds, milliseconds),
        )
        conn.execute("SELECT pg_advisory_xact_lock(%s)", (MIGRATION_LOCK_KEY,))
        conn.execute(
            "CREATE TABLE IF NOT EXISTS schema_migrations"
            " (version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now())"
        )
        current = conn.execute("SELECT COALESCE(MAX(version), 0) FROM schema_migrations").fetchone()[0]
        if current > latest:
            raise SchemaError(f"database schema version {current} is newer than this release supports ({latest})")
        for version, statements in migrations:
            if version <= current:
                continue
            for statement in statements:
                conn.execute(statement)
            conn.execute("INSERT INTO schema_migrations (version) VALUES (%s)", (version,))
            current = version
    return current


class MailboxStore:
    """The mailbox in Postgres. Call prepare() once the database should be there; until it succeeded every operation
    raises MailboxError."""

    def __init__(
        self,
        url: str,
        clock: Callable[[], datetime] = _now,
        migrations=MIGRATIONS,
        read_timeout: float = READ_TIMEOUT_SECONDS,
        write_timeout: float = WRITE_TIMEOUT_SECONDS,
        migration_timeout: float = MIGRATION_TIMEOUT_SECONDS,
    ):
        """Only parses the URL (ConfigError), it does not connect. `clock` returns the timezone-aware UTC time stamped
        on new rows (injected in tests, CODE-07)."""
        params = parse_url(url)
        self._url = url
        self._secrets = (str(params.get("password") or ""),)
        # the URL wins: these only fill in what it does not say
        self._connect_args = {"autocommit": True}
        for key, value in (("connect_timeout", CONNECT_TIMEOUT_SECONDS), ("application_name", "email-service")):
            if key not in params:
                self._connect_args[key] = value
        self._clock = clock
        self._migrations = migrations
        self.read_timeout, self.write_timeout = read_timeout, write_timeout
        self._migration_timeout = migration_timeout
        self._pool: ConnectionPool | None = None
        self._schema_version = 0
        self._closed = False
        self._lock = threading.Lock()

    @property
    def ready(self) -> bool:
        return self._pool is not None

    @property
    def schema_version(self) -> int:
        """The schema version the database is at after the migrations ran."""
        return self._schema_version

    def prepare(self) -> int:
        """Connect, run the pending migrations and open the pool. Returns the schema version.

        Raises MailboxError (try again later) or SchemaError (trying again cannot help)."""
        try:
            with psycopg.connect(self._url, **self._connect_args) as conn:
                version = migrate(conn, self._migrations, self._migration_timeout)
        except (psycopg.Error, OSError) as err:
            raise MailboxError(describe(err, self._secrets)) from None
        pool = ConnectionPool(
            self._url,
            kwargs=self._connect_args,
            min_size=POOL_MIN_SIZE,
            max_size=POOL_MAX_SIZE,
            timeout=self.write_timeout,
            reconnect_timeout=POOL_RECONNECT_SECONDS,
            name="mailbox",
            open=False,
        )
        pool.open(wait=False)
        with self._lock:
            if self._closed:
                pool.close(timeout=0)
                raise MailboxError("the mailbox is closed")
            self._pool, self._schema_version = pool, version
        return version

    def close(self, timeout: float = 1.0) -> None:
        with self._lock:
            self._closed = True
            pool, self._pool = self._pool, None
        if pool is not None:
            pool.close(timeout=timeout)

    @staticmethod
    def _checked_connection(pool: ConnectionPool, deadline: float) -> psycopg.Connection:
        """A pooled connection that answers; dead ones (database restart, failover) are thrown away on the way.

        Not the pool's own `check=` hook: after a failed check it sleeps a second, more than a read has."""
        for _ in range(POOL_MAX_SIZE + 1):
            conn = pool.getconn(timeout=max(deadline - time.monotonic(), 0.001))
            try:
                with client_deadline(conn, max(min(CHECK_TIMEOUT_SECONDS, deadline - time.monotonic()), 0.001)):
                    ConnectionPool.check_connection(conn)
                return conn
            except (psycopg.Error, OSError):
                conn.close()
                pool.putconn(conn)  # a closed connection is discarded and replaced
            except BaseException:
                pool.putconn(conn)
                raise
            if time.monotonic() >= deadline:
                break
        raise MailboxError("no working database connection")

    @contextlib.contextmanager
    def _transaction(self, budget: float) -> Iterator[psycopg.Connection]:
        """A pooled connection inside a transaction; waiting for it and using it share `budget` seconds."""
        pool = self._pool
        if pool is None:
            raise MailboxError("the mailbox is not ready yet")
        if budget <= 0:
            raise MailboxError("no time left for the mailbox")
        deadline = time.monotonic() + budget
        try:
            conn = self._checked_connection(pool, deadline)
            try:
                left = max(deadline - time.monotonic(), 0.001)
                with client_deadline(conn, left + CLIENT_MARGIN_SECONDS), conn.transaction():
                    conn.execute("SELECT set_config('statement_timeout', %s, true)", (str(max(int(left * 1000), 1)),))
                    yield conn
            finally:
                pool.putconn(conn)
        except UnicodeError as err:
            raise InvalidMail(f"{type(err).__name__}: text that cannot be encoded") from None
        except (psycopg.Error, OSError) as err:
            state = getattr(err, "sqlstate", None)
            permanent = isinstance(err, psycopg.DataError) or (state or "")[:2] in _PERMANENT_SQLSTATE_CLASSES
            if permanent:  # the message can quote the data: only the kind of error is passed on
                raise InvalidMail(f"{type(err).__name__}{f' [{state}]' if state else ''}") from None
            raise MailboxError(describe(err, self._secrets)) from None

    def add(
        self,
        event_id: str,
        order_id: str,
        to_addr: str,
        subject: str,
        html_body: str,
        text_body: str,
        send: bool = False,
    ) -> str | None:
        """Store a mail. Returns its id, or None when this event_id was stored before (replay: nothing changes).

        With `send`, a NEW mail also gets its pending row in email_sends, in the same transaction: there is never a
        stored mail that should be sent and is not queued, and a replay queues nothing.
        Raises MailboxError (retry) or InvalidMail (this mail can never be stored).
        """
        now = self._clock()
        with self._transaction(self.write_timeout) as conn:
            row = conn.execute(
                "INSERT INTO emails (id, event_id, order_id, to_addr, subject, html_body, text_body, created_at)"
                " VALUES (%s, %s, %s, %s, %s, %s, %s, %s)"
                " ON CONFLICT (event_id) DO NOTHING RETURNING id",
                (str(uuid.uuid4()), event_id, order_id, to_addr, subject, html_body, text_body, now),
            ).fetchone()
            if row and send:
                conn.execute(
                    "INSERT INTO email_sends (event_id, state, next_attempt_at, updated_at)"
                    " VALUES (%s, 'pending', %s, %s)",
                    (event_id, now, now),
                )
        return row[0] if row else None

    # -- the sent record (ses_sender.py) -------------------------------------

    def claim_send(self, token: str) -> PendingSend | None:
        """Take the oldest due send: from now on it is 'sending' under `token`, so no other replica takes it."""
        with self._transaction(self.write_timeout) as conn:
            row = conn.execute(
                "WITH due AS MATERIALIZED ("
                " SELECT event_id FROM email_sends WHERE state = 'pending' AND next_attempt_at <= %(now)s"
                " ORDER BY next_attempt_at, event_id LIMIT 1 FOR UPDATE SKIP LOCKED)"
                " UPDATE email_sends s SET state = 'sending', attempts = s.attempts + 1, claim_token = %(token)s,"
                " claimed_at = %(now)s, updated_at = %(now)s FROM due, emails e"
                " WHERE s.event_id = due.event_id AND e.event_id = s.event_id"
                " RETURNING s.event_id, s.claim_token, s.attempts,"
                " e.order_id, e.to_addr, e.subject, e.html_body, e.text_body",
                {"now": self._clock(), "token": token},
            ).fetchone()
        return None if row is None else PendingSend(*row)

    def release_send(self, token: str) -> None:
        """Undo a claim under which nothing was handed to SES: the row is due again and the attempt does not count."""
        with self._transaction(self.write_timeout) as conn:
            conn.execute(
                "UPDATE email_sends SET state = 'pending', attempts = attempts - 1, claim_token = NULL,"
                " claimed_at = NULL, updated_at = %s WHERE state = 'sending' AND claim_token = %s",
                (self._clock(), token),
            )

    def finish_send(
        self,
        send: PendingSend,
        state: str,
        error: str | None = None,
        message_id: str | None = None,
        retry_in: float = 0.0,
    ) -> bool:
        """Record what happened to a claimed send: 'sent', 'pending' (again in `retry_in` s), 'failed', 'unknown' or
        'blocked'. False when the row is no longer under this claim. 'sent' also replaces 'unknown': a success that
        could only be written after the claim had been given up on is still the truth."""
        now = self._clock()
        with self._transaction(self.write_timeout) as conn:
            row = conn.execute(
                "UPDATE email_sends SET state = %(state)s, last_error = %(error)s, ses_message_id = %(message_id)s,"
                " sent_at = %(sent_at)s, next_attempt_at = %(next)s, updated_at = %(now)s"
                " WHERE event_id = %(event_id)s AND claim_token = %(token)s AND state = ANY(%(from)s) RETURNING 1",
                {
                    "state": state,
                    "error": error,
                    "message_id": message_id,
                    "sent_at": now if state == "sent" else None,
                    "next": now + timedelta(seconds=retry_in),
                    "now": now,
                    "event_id": send.event_id,
                    "token": send.token,
                    "from": ["sending", "unknown"] if state == "sent" else ["sending"],
                },
            ).fetchone()
        return row is not None

    def expire_sends(self, older_than: float) -> list[str]:
        """Claims older than `older_than` seconds without a result (the sender died in between): SES may or may not
        have the mail, so they become 'unknown' and are not sent again. Returns their order ids."""
        now = self._clock()
        with self._transaction(self.write_timeout) as conn:
            rows = conn.execute(
                "UPDATE email_sends s SET state = 'unknown', last_error = 'claimed, but no result was recorded',"
                " updated_at = %s FROM emails e WHERE e.event_id = s.event_id AND s.state = 'sending'"
                " AND s.claimed_at < %s RETURNING e.order_id",
                (now, now - timedelta(seconds=older_than)),
            ).fetchall()
        return [r[0] for r in rows]

    def send_status(self, event_id: str) -> SendStatus | None:
        with self._transaction(self.write_timeout) as conn:
            row = conn.execute(
                "SELECT state, attempts, next_attempt_at, ses_message_id, last_error FROM email_sends"
                " WHERE event_id = %s",
                (event_id,),
            ).fetchone()
        return None if row is None else SendStatus(row[0], row[1], row[2].astimezone(UTC), row[3], row[4])

    def list_for_orders(self, order_ids: list[str], timeout: float | None = None) -> list[Mail]:
        """Mails of the given orders, newest first, WITHOUT bodies (the body fields are empty)."""
        order_ids = [i for i in order_ids if "\x00" not in i]  # Postgres text cannot hold NUL: no such mail exists
        if not order_ids:
            return []
        with self._transaction(self._read_budget(timeout)) as conn:
            rows = conn.execute(
                "SELECT id, order_id, to_addr, subject, created_at FROM emails"
                " WHERE order_id = ANY(%s) ORDER BY created_at DESC, seq DESC",
                (order_ids,),
            ).fetchall()
        return [Mail(r[0], r[1], r[2], r[3], "", "", r[4].astimezone(UTC)) for r in rows]

    def get(self, email_id: str, order_id: str, timeout: float | None = None) -> Mail | None:
        """One mail WITH bodies; None when the id is unknown or the mail belongs to another order."""
        if "\x00" in email_id or "\x00" in order_id:
            return None
        with self._transaction(self._read_budget(timeout)) as conn:
            r = conn.execute(
                "SELECT id, order_id, to_addr, subject, html_body, text_body, created_at FROM emails"
                " WHERE id = %s AND order_id = %s",
                (email_id, order_id),
            ).fetchone()
        return None if r is None else Mail(r[0], r[1], r[2], r[3], r[4], r[5], r[6].astimezone(UTC))

    def count(self) -> int:
        with self._transaction(self.write_timeout) as conn:
            return conn.execute("SELECT COUNT(*) FROM emails").fetchone()[0]

    def _read_budget(self, timeout: float | None) -> float:
        return self.read_timeout if timeout is None else min(self.read_timeout, timeout)


class NoMailbox:
    """What the service uses with Kafka off and no DATABASE_URL: nothing is ever stored, so the mailbox is empty."""

    ready = True

    def add(self, *_args, **_kwargs):
        raise MailboxError("no mailbox is configured (DATABASE_URL is empty)")

    def list_for_orders(self, order_ids: list[str], timeout: float | None = None) -> list[Mail]:
        return []

    def get(self, email_id: str, order_id: str, timeout: float | None = None) -> Mail | None:
        return None

    def count(self) -> int:
        return 0

    def close(self, timeout: float = 1.0) -> None:
        pass
