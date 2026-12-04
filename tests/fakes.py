"""In-memory stand-in for the Postgres mailbox, for the tests that do not need a database.

tests/test_mailbox_store.py runs its contract tests against this class AND against the real store, so the two cannot
drift apart unnoticed."""

import threading
import uuid
from collections.abc import Callable
from datetime import UTC, datetime

from mailbox_store import Mail


class FakeMailbox:
    ready = True

    def __init__(self, clock: Callable[[], datetime] = lambda: datetime.now(UTC)):
        self._clock = clock
        self._lock = threading.Lock()
        self._mails: dict[str, tuple[int, Mail]] = {}  # event_id -> (sequence, mail)

    def add(self, event_id, order_id, to_addr, subject, html_body, text_body):
        with self._lock:
            if event_id in self._mails:
                return None
            mail = Mail(str(uuid.uuid4()), order_id, to_addr, subject, html_body, text_body, self._clock())
            self._mails[event_id] = (len(self._mails), mail)
            return mail.id

    def _all(self):
        with self._lock:
            return list(self._mails.values())

    def list_for_orders(self, order_ids, timeout=None):
        found = [(m.created_at, seq, m) for seq, m in self._all() if m.order_id in order_ids]
        return [
            Mail(m.id, m.order_id, m.to_addr, m.subject, "", "", m.created_at)
            for _, _, m in sorted(found, key=lambda f: f[:2], reverse=True)
        ]

    def get(self, email_id, order_id, timeout=None):
        return next((m for _, m in self._all() if m.id == email_id and m.order_id == order_id), None)

    def count(self):
        return len(self._all())

    def close(self, timeout=1.0):
        pass
