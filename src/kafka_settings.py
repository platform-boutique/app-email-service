"""How to connect to Kafka: TLS and SASL/SCRAM from the environment.

The variable names are shared with checkout-service and order-service:

    KAFKA_SECURITY_PROTOCOL   PLAINTEXT (default, also when empty), SSL, SASL_PLAINTEXT or SASL_SSL
    KAFKA_SASL_MECHANISM      SCRAM-SHA-512 or SCRAM-SHA-256 (SASL protocols)
    KAFKA_SASL_USERNAME       (SASL protocols)
    KAFKA_SASL_PASSWORD       (SASL protocols; taken as it is, never logged)
    KAFKA_SSL_CA_FILE         PEM file with the CA of the brokers (TLS protocols); empty = the system trust store

With the protocol unset nothing changes: a plaintext connection without authentication. The broker's certificate and
host name are always verified; there is no switch to turn that off.
"""

import os
import ssl
from collections.abc import Mapping

PROTOCOLS = ("PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL")
MECHANISMS = ("SCRAM-SHA-512", "SCRAM-SHA-256")
_SASL_VARS = ("KAFKA_SASL_MECHANISM", "KAFKA_SASL_USERNAME", "KAFKA_SASL_PASSWORD")


class KafkaConfigError(ValueError):
    """The Kafka security variables do not fit together. The message never contains the password."""


def security_protocol(env: Mapping[str, str]) -> str:
    return env.get("KAFKA_SECURITY_PROTOCOL", "").strip().upper() or "PLAINTEXT"


def ignored_variables(env: Mapping[str, str]) -> list[str]:
    """Security variables that are set but have no effect with the chosen protocol (worth a warning)."""
    protocol = security_protocol(env)
    ignored = [] if protocol.startswith("SASL_") else [v for v in _SASL_VARS if env.get(v)]
    if not protocol.endswith("SSL") and env.get("KAFKA_SSL_CA_FILE", "").strip():
        ignored.append("KAFKA_SSL_CA_FILE")
    return ignored


def client_options(env: Mapping[str, str] = os.environ) -> dict:
    """Keyword arguments for kafka-python; empty for PLAINTEXT. Raises KafkaConfigError."""
    protocol = security_protocol(env)
    if protocol not in PROTOCOLS:
        raise KafkaConfigError(f"KAFKA_SECURITY_PROTOCOL {protocol!r}: use one of {', '.join(PROTOCOLS)}")
    if protocol == "PLAINTEXT":
        return {}
    options: dict = {"security_protocol": protocol}
    if protocol.startswith("SASL_"):
        mechanism = env.get("KAFKA_SASL_MECHANISM", "").strip().upper()
        if mechanism not in MECHANISMS:
            raise KafkaConfigError(f"KAFKA_SASL_MECHANISM must be one of {', '.join(MECHANISMS)} with {protocol}")
        username = env.get("KAFKA_SASL_USERNAME", "").strip()
        password = env.get("KAFKA_SASL_PASSWORD", "")
        missing = [n for n, v in (("KAFKA_SASL_USERNAME", username), ("KAFKA_SASL_PASSWORD", password)) if not v]
        if missing:
            raise KafkaConfigError(f"{' and '.join(missing)} must be set with {protocol}")
        options.update(sasl_mechanism=mechanism, sasl_plain_username=username, sasl_plain_password=password)
    if protocol.endswith("SSL"):
        ca_file = env.get("KAFKA_SSL_CA_FILE", "").strip()
        if ca_file:
            try:
                ssl.create_default_context(cafile=ca_file)  # fail at start, not on every connection attempt
            except (OSError, ssl.SSLError) as err:
                raise KafkaConfigError(
                    f"KAFKA_SSL_CA_FILE {ca_file} cannot be used as a CA file ({type(err).__name__})"
                ) from None
            options["ssl_cafile"] = ca_file
    return options
