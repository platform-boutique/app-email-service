"""Kafka TLS and SASL/SCRAM from the environment. No broker: the live check is the secure overlay (local/)."""

import json
import logging
import subprocess
import sys
import threading

import pytest

from consumer import KafkaNetworkNoise, OrdersPlacedConsumer
from kafka_settings import KafkaConfigError, client_options, ignored_variables, security_protocol
from tests.test_lifecycle import _clean_env, _free_port, app_dir  # noqa: F401  (app_dir is a fixture)

SCRAM = {
    "KAFKA_SECURITY_PROTOCOL": "SASL_SSL",
    "KAFKA_SASL_MECHANISM": "SCRAM-SHA-512",
    "KAFKA_SASL_USERNAME": "email-service",
    "KAFKA_SASL_PASSWORD": "s3cretpassword",
}


@pytest.fixture(scope="module")
def ca_file(tmp_path_factory):
    path = tmp_path_factory.mktemp("ca") / "ca.crt"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1", "-subj", "/CN=test-ca",
         "-keyout", str(path.with_suffix(".key")), "-out", str(path)],
        check=True, capture_output=True, timeout=60,
    )  # fmt: skip
    return str(path)


@pytest.mark.parametrize("env", [{}, {"KAFKA_SECURITY_PROTOCOL": ""}, {"KAFKA_SECURITY_PROTOCOL": " plaintext "}])
def test_unset_means_plaintext_with_no_extra_options(env):
    assert client_options(env) == {} and security_protocol(env) == "PLAINTEXT"


def test_scram_over_tls_with_a_ca_file(ca_file):
    assert client_options({**SCRAM, "KAFKA_SSL_CA_FILE": ca_file}) == {
        "security_protocol": "SASL_SSL",
        "sasl_mechanism": "SCRAM-SHA-512",
        "sasl_plain_username": "email-service",
        "sasl_plain_password": "s3cretpassword",
        "ssl_cafile": ca_file,
    }


def test_without_a_ca_file_the_system_trust_store_is_used():
    assert "ssl_cafile" not in client_options(SCRAM)


def test_other_protocols(ca_file):
    assert client_options({"KAFKA_SECURITY_PROTOCOL": "ssl", "KAFKA_SSL_CA_FILE": ca_file}) == {
        "security_protocol": "SSL",
        "ssl_cafile": ca_file,
    }
    plain = client_options(
        {**SCRAM, "KAFKA_SECURITY_PROTOCOL": "SASL_PLAINTEXT", "KAFKA_SASL_MECHANISM": "scram-sha-256"}
    )
    assert plain["sasl_mechanism"] == "SCRAM-SHA-256" and "ssl_cafile" not in plain


@pytest.mark.parametrize(
    "change, names",
    [
        ({"KAFKA_SECURITY_PROTOCOL": "TLS"}, "KAFKA_SECURITY_PROTOCOL"),
        ({"KAFKA_SASL_MECHANISM": ""}, "KAFKA_SASL_MECHANISM"),
        ({"KAFKA_SASL_MECHANISM": "PLAIN"}, "KAFKA_SASL_MECHANISM"),
        ({"KAFKA_SASL_USERNAME": " "}, "KAFKA_SASL_USERNAME"),
        ({"KAFKA_SASL_PASSWORD": ""}, "KAFKA_SASL_PASSWORD"),
        ({"KAFKA_SSL_CA_FILE": "/does/not/exist.crt"}, "KAFKA_SSL_CA_FILE"),
        ({"KAFKA_SSL_CA_FILE": __file__}, "KAFKA_SSL_CA_FILE"),  # not a certificate
    ],
)
def test_inconsistent_settings_are_refused_without_quoting_the_password(change, names):
    with pytest.raises(KafkaConfigError, match=names) as err:
        client_options({**SCRAM, **change})
    assert "s3cretpassword" not in str(err.value)


def test_variables_without_effect_are_named():
    assert ignored_variables({"KAFKA_SASL_PASSWORD": "x", "KAFKA_SSL_CA_FILE": "y"}) == [
        "KAFKA_SASL_PASSWORD",
        "KAFKA_SSL_CA_FILE",
    ]
    assert ignored_variables(SCRAM) == []


@pytest.mark.parametrize("secure", [False, True])
def test_the_real_client_accepts_the_options_and_never_asks_for_topic_creation(store, monkeypatch, ca_file, secure):
    import kafka

    seen = {}
    real = kafka.KafkaConsumer

    def spy(**kwargs):
        seen.update(kwargs)
        return real(**{**kwargs, "bootstrap_timeout_ms": 200})

    monkeypatch.setattr(kafka, "KafkaConsumer", spy)
    options = client_options({**SCRAM, "KAFKA_SSL_CA_FILE": ca_file}) if secure else {}
    consumer = OrdersPlacedConsumer([f"127.0.0.1:{_free_port()}"], "g", store, threading.Event(), security=options)
    with pytest.raises(kafka.errors.KafkaError):  # nobody listens: a connection error, not a refused argument
        consumer._kafka_consumer()
    assert seen["allow_auto_create_topics"] is False
    assert seen.get("security_protocol") == ("SASL_SSL" if secure else None)


@pytest.mark.parametrize(
    "security, hinted",
    [
        ({}, None),
        ({"security_protocol": "SSL"}, "KAFKA_SSL_CA_FILE and the broker log"),
        ({"security_protocol": "SASL_SSL", "sasl_plain_password": "s3cretpassword"}, "KAFKA_SASL_PASSWORD"),
    ],
)
def test_a_secured_connection_that_keeps_failing_warns_what_to_check(store, caplog, security, hinted):
    stop, attempts = threading.Event(), []

    def factory():
        attempts.append(1)
        if len(attempts) == 5:
            stop.set()
        raise OSError("no brokers available")

    consumer = OrdersPlacedConsumer(
        ["b:9092"], "g", store, stop, consumer_factory=factory, security=security, backoff_initial=0.001
    )
    with caplog.at_level(logging.INFO, logger="email-service"):
        consumer.run()
    warnings = [r.getMessage() for r in caplog.records if r.levelno >= logging.WARNING]
    if hinted is None:
        assert warnings == []  # plaintext: as before
    else:
        assert len(warnings) == 1 and "(attempt 3)" in warnings[0] and hinted in warnings[0]
    assert "s3cretpassword" not in caplog.text


_AUTH = "<KafkaConnection>: SaslAuthenticate failed: SaslAuthenticationFailedError"
_CERT = "<KafkaSSLTransport [b:9092]>: handshake: CERTIFICATE_VERIFY_FAILED"
_NOISE = "<KafkaSSLTransport [b:9092]>: socket disconnected"


@pytest.mark.parametrize(
    "name, level, message, kept",
    [
        ("kafka.net.connection", logging.ERROR, _AUTH, True),
        ("kafka.net.transport", logging.ERROR, _CERT, True),
        ("kafka.net.transport", logging.ERROR, _NOISE, False),
        ("kafka.net.manager", logging.WARNING, "Bootstrap attempt failed, retrying in 0.4s", False),
        ("kafka.net.connection", logging.INFO, "Authenticated via SASL", False),
        ("kafka.coordinator", logging.WARNING, "Marking the coordinator dead", True),
    ],
)
def test_only_tls_and_authentication_failures_survive_of_the_network_noise(name, level, message, kept):
    record = logging.LogRecord(name, level, "f.py", 1, message, None, None)
    assert KafkaNetworkNoise().filter(record) is kept


def test_incomplete_sasl_settings_stop_the_start_with_a_json_error(app_dir):  # noqa: F811
    proc = subprocess.run(
        [sys.executable, "src/server.py"],
        cwd=app_dir,
        env=_clean_env(
            PORT=str(_free_port()),
            PYTHONUNBUFFERED="1",
            KAFKA_BROKERS="127.0.0.1:1",
            DATABASE_URL="postgres://u:p@127.0.0.1:1/d",
            KAFKA_SECURITY_PROTOCOL="SASL_SSL",
            KAFKA_SASL_PASSWORD="s3cretpassword",
        ),
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert proc.returncode == 1
    assert "s3cretpassword" not in proc.stdout + proc.stderr
    last = json.loads(proc.stdout.splitlines()[-1])
    assert last["message"] == "invalid configuration" and "KAFKA_SASL_MECHANISM" in last["error"]
