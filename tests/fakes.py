"""In-memory stand-in for the Postgres mailbox, for the tests that do not need a database.

tests/test_mailbox_store.py runs its contract tests against this class AND against the real store, so the two cannot
drift apart unnoticed."""

import threading
import uuid
from collections.abc import Callable
from datetime import UTC, datetime, timedelta

from mailbox_store import Mail, PendingSend, SendStatus


class FakeMailbox:
    ready = True

    def __init__(self, clock: Callable[[], datetime] = lambda: datetime.now(UTC)):
        self._clock = clock
        self._lock = threading.Lock()
        self._mails: dict[str, tuple[int, Mail]] = {}  # event_id -> (sequence, mail)
        self._sends: dict[str, dict] = {}  # event_id -> row of email_sends

    def add(self, event_id, order_id, to_addr, subject, html_body, text_body, send=False):
        with self._lock:
            if event_id in self._mails:
                return None
            mail = Mail(str(uuid.uuid4()), order_id, to_addr, subject, html_body, text_body, self._clock())
            self._mails[event_id] = (len(self._mails), mail)
            if send:
                self._sends[event_id] = dict(
                    state="pending",
                    attempts=0,
                    due=self._clock(),
                    token=None,
                    claimed=None,
                    message_id=None,
                    error=None,
                )
            return mail.id

    def claim_send(self, token):
        with self._lock:
            now = self._clock()
            due = sorted(
                (row["due"], event_id)
                for event_id, row in self._sends.items()
                if row["state"] == "pending" and row["due"] <= now
            )
            if not due:
                return None
            event_id = due[0][1]
            row, mail = self._sends[event_id], self._mails[event_id][1]
            row.update(state="sending", attempts=row["attempts"] + 1, token=token, claimed=now)
            return PendingSend(
                event_id, token, row["attempts"], mail.order_id, mail.to_addr, mail.subject, mail.html_body,
                mail.text_body,
            )  # fmt: skip

    def release_send(self, token):
        with self._lock:
            for row in self._sends.values():
                if row["state"] == "sending" and row["token"] == token:
                    row.update(state="pending", attempts=row["attempts"] - 1, token=None, claimed=None)

    def finish_send(self, send, state, error=None, message_id=None, retry_in=0.0):
        with self._lock:
            row = self._sends.get(send.event_id)
            allowed = ("sending", "unknown") if state == "sent" else ("sending",)
            if row is None or row["token"] != send.token or row["state"] not in allowed:
                return False
            row.update(state=state, error=error, message_id=message_id, due=self._clock() + timedelta(seconds=retry_in))
            return True

    def expire_sends(self, older_than):
        with self._lock:
            limit, expired = self._clock() - timedelta(seconds=older_than), []
            for event_id, row in self._sends.items():
                if row["state"] == "sending" and row["claimed"] < limit:
                    row.update(state="unknown", error="claimed, but no result was recorded")
                    expired.append(self._mails[event_id][1].order_id)
            return expired

    def send_status(self, event_id):
        with self._lock:
            row = self._sends.get(event_id)
            if row is None:
                return None
            return SendStatus(row["state"], row["attempts"], row["due"], row["message_id"], row["error"])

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
