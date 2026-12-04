"""The shutdown window: it holds the longest work in flight and the process still ends within 10 s (CODE-04)."""

import threading
from concurrent import futures

import grpc
import pytest

import mailbox_store
import ses_sender
import telemetry
from consumer import Position, handle_message
from tests.conftest import event_bytes
from tests.test_ses_sender import SETTINGS, wait_until


@pytest.fixture()
def server(stubs):
    import server as module  # needs the generated stubs

    return module


def test_the_window_holds_the_longest_work_in_flight_and_ends_within_ten_seconds(server):
    send = ses_sender.SES_CONNECT_TIMEOUT_SECONDS + ses_sender.SES_READ_TIMEOUT_SECONDS
    store = mailbox_store.WRITE_TIMEOUT_SECONDS + mailbox_store.CLIENT_MARGIN_SECONDS
    assert max(send, store) < server.SHUTDOWN_GRACE_SECONDS
    assert server.SHUTDOWN_GRACE_SECONDS + telemetry.SHUTDOWN_TIMEOUT_SECONDS + server.STORE_CLOSE_SECONDS < 10


class SlowSes:
    def __init__(self):
        self.called, self.answer = threading.Event(), threading.Event()

    def send_email(self, **_request):
        self.called.set()
        assert self.answer.wait(60)
        return {"MessageId": "late"}


def _running_sender(server, store):
    handle_message(store, Position("orders.placed", 0, 0), event_bytes(email="someone@example.com"), SETTINGS.allows)
    client, stop = SlowSes(), threading.Event()
    sender = ses_sender.SesSender(SETTINGS, store, stop, client_factory=lambda s: (client, lambda: None), idle=0.01)
    workers = server.MailboxWorkers(store, [sender], stop)
    workers.start()
    assert client.called.wait(30)
    stop.set()  # SIGTERM while SES has not answered yet
    grpc_server = grpc.server(futures.ThreadPoolExecutor(max_workers=1))
    grpc_server.start()
    return client, workers, grpc_server


def test_shutdown_waits_for_the_send_in_flight_and_its_result_is_recorded(server, store):
    client, workers, grpc_server = _running_sender(server, store)
    done = threading.Event()
    thread = threading.Thread(target=lambda: (server.shutdown(grpc_server, workers, grace=60), done.set()))
    thread.start()
    assert not done.wait(0.3)  # still waiting for SES
    client.answer.set()
    assert done.wait(30)
    assert store.send_status("evt-ORD-123").state == "sent"
    assert workers.join(0)


def test_shutdown_leaves_a_send_that_outlasts_the_window_to_expire(server, store, caplog):
    client, workers, grpc_server = _running_sender(server, store)
    server.logger.addHandler(caplog.handler)
    try:
        server.shutdown(grpc_server, workers, grace=0.2)
    finally:
        server.logger.removeHandler(caplog.handler)
    assert store.send_status("evt-ORD-123").state == "sending"  # later 'unknown': never sent twice
    assert "did not stop in time" in caplog.text
    client.answer.set()
    wait_until(lambda: workers.join(0))
