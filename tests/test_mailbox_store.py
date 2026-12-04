"""The mailbox: idempotency, ordering, ownership, migrations, bounded time.

The contract tests run against the in-memory stand-in (always) and the real Postgres store (opt-in, see
tests/postgres.py); everything else needs Postgres.
"""

import os
import threading
import time
from datetime import UTC, datetime, timedelta

import psycopg
import pytest

import mailbox_store
from mailbox_store import (
    MIGRATIONS,
    ConfigError,
    InvalidMail,
    MailboxError,
    MailboxStore,
    NoMailbox,
    SchemaError,
    parse_url,
)
from tests.fakes import FakeMailbox
from tests.postgres import FreezableProxy

LATEST = MIGRATIONS[-1][0]
NEXT = LATEST + 1
# Generous upper bound for "this call is bounded": the budgets under test are below 2 s, without a bound they would
# hang for ever. Nothing depends on the exact duration.
BOUNDED = 20


@pytest.fixture(params=["fake", "postgres"])
def mailbox(request):
    if request.param == "postgres":
        return request.getfixturevalue("pg_store")
    return FakeMailbox()


def add(store, event_id, order_id="ORD-1", subject="s", html="h", text="t", to="a@example.com"):
    return store.add(event_id, order_id, to, subject, html, text)


# ---------------------------------------------------------------------------
# contract (stand-in and Postgres)
# ---------------------------------------------------------------------------


def test_add_is_idempotent_by_event_id(mailbox):
    first = add(mailbox, "evt-1")
    again = add(mailbox, "evt-1")
    assert first is not None and again is None
    assert mailbox.count() == 1


def test_same_order_with_another_event_id_is_another_mail(mailbox):
    add(mailbox, "evt-1")
    add(mailbox, "evt-2")
    assert mailbox.count() == 2


def test_list_is_newest_first_without_bodies(mailbox):
    add(mailbox, "evt-1", "ORD-1", "first", "<p>1</p>", "t1")
    add(mailbox, "evt-2", "ORD-2", "second", "<p>2</p>", "t2")
    add(mailbox, "evt-3", "ORD-3", "other order", "<p>3</p>", "t3")
    mails = mailbox.list_for_orders(["ORD-1", "ORD-2"])
    assert [m.subject for m in mails] == ["second", "first"]
    assert all(m.html_body == "" and m.text_body == "" for m in mails)
    assert mails[0].created_at.tzinfo is not None


def test_list_of_unknown_or_no_orders_is_empty(mailbox):
    add(mailbox, "evt-1")
    assert mailbox.list_for_orders(["nope"]) == []
    assert mailbox.list_for_orders([]) == []


def test_list_treats_order_ids_as_data_and_takes_many(mailbox):
    add(mailbox, "evt-1", "ORD-1", "mine")
    add(mailbox, "evt-2", "x' OR '1'='1", "odd id")
    assert [m.subject for m in mailbox.list_for_orders(["x' OR '1'='1"])] == ["odd id"]
    assert mailbox.list_for_orders(["' OR 1=1 --"]) == []
    many = [f"ORD-{i}" for i in range(5000)]
    assert [m.subject for m in mailbox.list_for_orders(many)] == ["mine"]


def test_get_returns_bodies_only_for_the_owning_order(mailbox):
    mail_id = add(mailbox, "evt-1", html="<p>hi é\U0001f600</p>", text="hi")
    mail = mailbox.get(mail_id, "ORD-1")
    assert mail.html_body == "<p>hi é\U0001f600</p>" and mail.text_body == "hi" and mail.to_addr == "a@example.com"
    assert mailbox.get(mail_id, "ORD-2") is None
    assert mailbox.get("unknown", "ORD-1") is None


# ---------------------------------------------------------------------------
# configuration (no database needed)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "url",
    [
        "not a connection string s3cret",
        "postgres://u:s3cret@[broken/db",
        "postgres://u:pa@s3cret@host/db",  # unencoded '@' in the password
        "postgres://u:s3cret@host/db?no_such_option=1",
    ],
)
def test_an_unusable_url_is_refused_without_quoting_it(url):
    with pytest.raises(ConfigError) as err:
        MailboxStore(url)
    assert "s3cret" not in str(err.value) and err.value.__cause__ is None


def test_tls_options_come_from_the_url():
    params = parse_url("postgres://u:p@db.example:5432/email?sslmode=verify-full&sslrootcert=/etc/ca/rds.pem")
    assert params["sslmode"] == "verify-full" and params["sslrootcert"] == "/etc/ca/rds.pem"


def test_the_url_wins_over_the_default_connect_timeout():
    assert MailboxStore("postgres://u:p@h/d")._connect_args["connect_timeout"] == 5
    assert "connect_timeout" not in MailboxStore("postgres://u:p@h/d?connect_timeout=2")._connect_args


def test_reads_are_bounded_below_the_callers_deadlines():
    store = MailboxStore("postgres://u:p@h/d")
    assert store.read_timeout < 1.0 and store.write_timeout <= 5.0
    assert store._read_budget(None) == store.read_timeout
    assert store._read_budget(0.2) == 0.2 and store._read_budget(60) == store.read_timeout


def test_operations_before_the_database_is_ready_fail_as_retryable():
    store = MailboxStore("postgres://u:p@127.0.0.1:1/d")
    assert not store.ready
    with pytest.raises(MailboxError, match="not ready"):
        add(store, "evt-1")


def test_an_unreachable_database_is_a_retryable_error_without_the_password():
    store = MailboxStore("postgres://u:s3cretpassword@127.0.0.1:1/d")
    with pytest.raises(MailboxError) as err:
        store.prepare()
    assert "s3cretpassword" not in str(err.value) and not store.ready


def test_no_mailbox_is_empty_and_cannot_store():
    store = NoMailbox()
    assert store.ready and store.list_for_orders(["x"]) == [] and store.get("a", "b") is None
    with pytest.raises(MailboxError):
        store.add("e", "o", "a@example.com", "s", "h", "t")


def test_migration_numbers_are_consecutive_from_one():
    assert [v for v, _ in MIGRATIONS] == list(range(1, len(MIGRATIONS) + 1))


def test_the_default_clock_is_timezone_aware_utc():
    assert mailbox_store._now().tzinfo is not None


# ---------------------------------------------------------------------------
# Postgres: schema and migrations
# ---------------------------------------------------------------------------


def query(url, sql, *args):
    with psycopg.connect(url, autocommit=True) as conn:
        cur = conn.execute(sql, args or None)
        return cur.fetchall() if cur.description else None


def versions(url):
    return [r[0] for r in query(url, "SELECT version FROM schema_migrations ORDER BY version")]


def open_store(url, **kwargs):
    store = MailboxStore(url, **kwargs)
    store.prepare()
    return store


def test_a_new_database_is_migrated_to_the_latest_version(pg_url):
    store = open_store(pg_url)
    assert store.schema_version == LATEST and store.ready
    store.close()
    assert versions(pg_url) == list(range(1, LATEST + 1))


def test_the_event_id_is_unique_in_the_database(pg_url):
    open_store(pg_url).close()
    insert = (
        "INSERT INTO emails (id, event_id, order_id, to_addr, subject, html_body, text_body, created_at)"
        " VALUES (%s, 'same', 'o', 'a', 's', 'h', 't', now())"
    )
    query(pg_url, insert, "1")
    with pytest.raises(psycopg.errors.UniqueViolation):
        query(pg_url, insert, "2")


def test_opening_again_changes_nothing_and_keeps_the_mails(pg_url):
    first = open_store(pg_url)
    add(first, "evt-1")
    first.close()
    second = open_store(pg_url)
    assert second.count() == 1 and add(second, "evt-1") is None  # replay after a restart
    second.close()
    assert versions(pg_url) == list(range(1, LATEST + 1))


@pytest.mark.parametrize("attempt", range(3))
def test_three_replicas_starting_at_once_migrate_exactly_once(pg_url, attempt):
    stores = [MailboxStore(pg_url) for _ in range(3)]
    barrier, failures = threading.Barrier(3), []

    def start(store):
        try:
            barrier.wait(30)
            store.prepare()
        except Exception as err:
            failures.append(err)

    threads = [threading.Thread(target=start, args=(s,)) for s in stores]
    [t.start() for t in threads]
    [t.join(60) for t in threads]
    assert failures == [] and [s.schema_version for s in stores] == [LATEST] * 3
    assert versions(pg_url) == list(range(1, LATEST + 1))
    [s.close() for s in stores]


def test_replicas_storing_the_same_event_at_once_store_one_row(pg_url):
    stores = [open_store(pg_url) for _ in range(3)]
    barrier, results = threading.Barrier(9), []

    def store_it(store):
        barrier.wait(30)
        results.append(add(store, "evt-1"))

    threads = [threading.Thread(target=store_it, args=(stores[i % 3],)) for i in range(9)]
    [t.start() for t in threads]
    [t.join(60) for t in threads]
    assert len(results) == 9 and sum(r is not None for r in results) == 1 and stores[0].count() == 1
    [s.close() for s in stores]


def test_a_newer_database_is_refused(pg_url):
    open_store(pg_url).close()
    query(pg_url, "INSERT INTO schema_migrations (version) VALUES (%s)", NEXT)
    with pytest.raises(SchemaError):
        MailboxStore(pg_url).prepare()


def test_later_migrations_run_in_order_and_only_once(pg_url):
    more = (
        *MIGRATIONS,
        (
            NEXT,
            ("ALTER TABLE emails ADD COLUMN read_at timestamptz", "CREATE INDEX emails_read_at ON emails (read_at)"),
        ),
    )
    s = open_store(pg_url)
    add(s, "evt-1")
    s.close()
    s = open_store(pg_url, migrations=more)  # an upgrade of an existing database
    assert s.schema_version == NEXT and s.count() == 1
    s.close()
    s = open_store(pg_url, migrations=more)  # and again: the ALTER TABLE must not run twice
    assert s.schema_version == NEXT
    s.close()


def test_a_failing_migration_is_rolled_back_completely(pg_url):
    open_store(pg_url).close()
    broken = (*MIGRATIONS, (NEXT, ("ALTER TABLE emails ADD COLUMN ok text", "THIS IS NOT SQL")))
    with pytest.raises(MailboxError):
        MailboxStore(pg_url, migrations=broken).prepare()
    assert versions(pg_url) == list(range(1, LATEST + 1))
    assert query(pg_url, "SELECT 1 FROM information_schema.columns WHERE column_name = 'ok'") == []
    open_store(pg_url).close()  # and the database is still usable by the released code


def test_a_migration_waits_for_the_replica_that_is_migrating(pg_url):
    with psycopg.connect(pg_url, autocommit=True) as other:
        other.execute("SELECT pg_advisory_lock(%s)", (mailbox_store.MIGRATION_LOCK_KEY,))
        with pytest.raises(MailboxError):  # bounded: gives up and is retried by the caller
            MailboxStore(pg_url, migration_timeout=0.5).prepare()
        store = MailboxStore(pg_url, migration_timeout=60)
        thread = threading.Thread(target=store.prepare)
        thread.start()
        waiting = "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND NOT granted"
        deadline = time.monotonic() + 30
        while other.execute(waiting).fetchone()[0] == 0:
            assert time.monotonic() < deadline, "the second replica never waited for the lock"
        other.execute("SELECT pg_advisory_unlock(%s)", (mailbox_store.MIGRATION_LOCK_KEY,))
        thread.join(60)
    assert store.ready and store.schema_version == LATEST
    store.close()


def test_created_at_comes_from_the_injected_clock_and_orders_the_list(pg_url):
    now = [datetime(2026, 11, 14, 12, 0, 0, tzinfo=UTC)]
    s = open_store(pg_url, clock=lambda: now[0])
    add(s, "evt-1", subject="older")
    add(s, "evt-2", subject="same instant, stored later")
    now[0] -= timedelta(minutes=30)  # the wall clock jumped back: the list still follows the stamped time
    add(s, "evt-3", subject="stamped earlier")
    mails = s.list_for_orders(["ORD-1"])
    assert [m.subject for m in mails] == ["same instant, stored later", "older", "stamped earlier"]
    assert mails[1].created_at == datetime(2026, 11, 14, 12, 0, 0, tzinfo=UTC)
    s.close()


# ---------------------------------------------------------------------------
# Postgres: what can never be stored, and bounded time
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "event_id, html",
    [
        ("evt-1", "a NUL \x00 byte"),
        ("evt-1", "a lone surrogate \ud800"),
        (os.urandom(8000).hex(), "an event id longer than an index entry"),
    ],
)
def test_data_the_database_cannot_hold_is_not_retried(pg_store, event_id, html):
    with pytest.raises(InvalidMail) as err:
        add(pg_store, event_id, html=html)
    assert "a@example.com" not in str(err.value) and html not in str(err.value)
    assert add(pg_store, "evt-ok") is not None  # the pool is fine afterwards


def test_ids_with_a_nul_byte_find_nothing(pg_store):
    assert pg_store.list_for_orders(["a\x00b"]) == []
    assert pg_store.get("a\x00", "ORD-1") is None


def test_a_locked_table_ends_in_the_server_side_statement_timeout(pg_url):
    store = open_store(pg_url, read_timeout=0.5, write_timeout=0.5)
    with psycopg.connect(pg_url) as other:
        other.execute("LOCK TABLE emails IN ACCESS EXCLUSIVE MODE")
        for call in (lambda: store.list_for_orders(["ORD-1"]), lambda: add(store, "evt-1")):
            started = time.monotonic()
            with pytest.raises(MailboxError) as err:
                call()
            assert time.monotonic() - started < BOUNDED
            assert "57014" in str(err.value)  # query_canceled: the server enforced it
        other.rollback()
    assert add(store, "evt-1") is not None
    store.close()


def test_a_database_that_stops_answering_cannot_hold_a_call_and_the_pool_recovers(pg_url):
    proxy = FreezableProxy(pg_url)
    store = open_store(proxy.url, read_timeout=0.5, write_timeout=1.0)
    try:
        add(store, "evt-1")
        proxy.freeze()
        for call in (lambda: store.list_for_orders(["ORD-1"]), lambda: add(store, "evt-2")):
            started = time.monotonic()
            with pytest.raises(MailboxError):
                call()
            assert time.monotonic() - started < BOUNDED
        proxy.thaw()
        deadline = time.monotonic() + 60
        while True:  # the pool replaces the connections it had to cut
            try:
                assert len(store.list_for_orders(["ORD-1"])) >= 1
                break
            except MailboxError:
                assert time.monotonic() < deadline, "the pool never recovered"
    finally:
        store.close()
        proxy.close()


def test_connections_killed_by_the_server_are_replaced(pg_url):
    store = open_store(pg_url)
    add(store, "evt-1")
    query(pg_url, "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE application_name = 'email-service'")
    assert len(store.list_for_orders(["ORD-1"])) == 1  # the check before the checkout notices, no failed read
    store.close()


def test_a_wrong_password_is_a_retryable_error_that_does_not_quote_it(pg_url):
    from urllib.parse import urlsplit, urlunsplit

    parts = urlsplit(pg_url)
    host = parts.netloc.rsplit("@", 1)[1]
    wrong = urlunsplit(parts._replace(netloc=f"{parts.username}:wrongs3cret@{host}"))
    with pytest.raises(MailboxError) as err:
        MailboxStore(wrong).prepare()
    assert "password authentication failed" in str(err.value) and "wrongs3cret" not in str(err.value)
