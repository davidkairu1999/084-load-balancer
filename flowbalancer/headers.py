"""Bounded bidirectional header sanitization, including Connection-nominated fields."""

import re

TOKEN = re.compile(rb"^[!#$%&'*+.^_`|~0-9A-Za-z-]+$")
HOP = {
    b"connection",
    b"keep-alive",
    b"proxy-connection",
    b"proxy-authenticate",
    b"proxy-authorization",
    b"te",
    b"trailer",
    b"transfer-encoding",
    b"upgrade",
}


def sanitize(headers, *, request=False):
    if len(headers) > 64 or sum(len(name) + len(value) for name, value in headers) > 8192:
        raise ValueError("header count or aggregate byte limit exceeded")
    normalized, nominated = [], set()
    for name, value in headers:
        if (
            not TOKEN.fullmatch(name)
            or len(value) > 2048
            or any(byte < 32 and byte != 9 or byte == 127 for byte in value)
        ):
            raise ValueError("invalid or oversized header field")
        name = name.lower()
        normalized.append((name, value))
        if name == b"connection":
            for token in value.split(b","):
                token = token.strip().lower()
                if not TOKEN.fullmatch(token):
                    raise ValueError("invalid Connection token")
                nominated.add(token)
    removed = HOP | nominated | {b"content-length", b"via"}
    if request:
        removed |= {b"host", b"accept-encoding", b"forwarded"}
    result = [
        (name, value)
        for name, value in normalized
        if name not in removed and not (request and name.startswith(b"x-forwarded-"))
    ]
    result.append((b"via", b"1.1 flowbalancer"))
    return result
