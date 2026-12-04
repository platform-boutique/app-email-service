"""What must not reach a log line or the database's error column: e-mail addresses (OBS-30)."""

import re

# deliberately wide: better to blank something that only looks like an address
_ADDRESS = re.compile(r"[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+(?:@|%40)[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+")


def redact_addresses(text: str) -> str:
    return _ADDRESS.sub("[email]", text)
