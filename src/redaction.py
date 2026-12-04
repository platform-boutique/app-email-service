"""What must not reach a log line (or the database's error column): e-mail addresses, passwords in connection strings
(OBS-30). Applied to every log record, library lines included, as a last line of defence: the code itself does not
put such values into messages."""

import re

# deliberately wide: better to blank something that only looks like an address
_ADDRESS = re.compile(r"[A-Za-z0-9._%+'-]+(?:@|%40)[A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+")
_URL_PASSWORD = re.compile(r"([A-Za-z][A-Za-z0-9+.-]*://[^\s/:@'\"]*:)[^\s@'\"]+@")
_PASSWORD_VALUE = re.compile(r"(?i)\b((?:sasl_plain_)?password)(\s*=\s*)('[^']*'|\"[^\"]*\"|[^\s&;,)]+)")


def redact(text: str) -> str:
    text = _URL_PASSWORD.sub(r"\1[redacted]@", text)  # first: "user:pw@host.name" also looks like an address
    text = _PASSWORD_VALUE.sub(r"\1\2[redacted]", text)
    return _ADDRESS.sub("[email]", text)
