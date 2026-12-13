"""Fixed destinations and strict bounded local configuration."""

import hashlib
import json
import math
import os
import stat
from pathlib import Path
from types import MappingProxyType
from urllib.parse import urlsplit

from pydantic import BaseModel, ConfigDict, Field, field_validator

UPSTREAM_IDS = ("upstream-a", "upstream-b")
REQUEST_BYTES = 4096
RESPONSE_BYTES = 16384


def strict_json(raw):
    def pairs(items):
        value = {}
        for key, item in items:
            if key in value:
                raise ValueError("duplicate JSON key")
            value[key] = item
        return value

    def number(text):
        value = float(text)
        if not math.isfinite(value):
            raise ValueError("nonfinite JSON number")
        return value

    def constant(_text):
        raise ValueError("nonfinite JSON constant")

    try:
        value = json.loads(
            raw, object_pairs_hook=pairs, parse_float=number, parse_constant=constant
        )
    except (RecursionError, OverflowError) as error:
        raise ValueError("JSON parser bound exceeded") from error
    pending = [(value, 1)]
    while pending:
        item, depth = pending.pop()
        if isinstance(item, (dict, list)):
            if depth > 16:
                raise ValueError("JSON nesting exceeds 16")
            pending.extend(
                (child, depth + 1) for child in (item.values() if isinstance(item, dict) else item)
            )
    return value


def endpoint(value):
    if type(value) is not str or any(ord(char) < 33 or ord(char) == 127 for char in value):
        raise ValueError("invalid endpoint text")
    parsed = urlsplit(value)
    port = parsed.port
    if (
        parsed.scheme != "http"
        or parsed.hostname != "127.0.0.1"
        or not port
        or parsed.username
        or parsed.password
        or parsed.path not in {"", "/"}
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("endpoint must be an explicit IPv4 loopback HTTP URL")
    return f"http://127.0.0.1:{port}"


class StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, frozen=True)


class Upstream(StrictModel):
    id: str
    url: str

    @field_validator("id")
    @classmethod
    def known_id(cls, value):
        if value not in UPSTREAM_IDS:
            raise ValueError("upstream ID is not allowlisted")
        return value

    _endpoint = field_validator("url")(endpoint)


class Manifest(StrictModel):
    schema_version: int
    upstreams: list[Upstream] = Field(min_length=2, max_length=2)


class Membership:
    def __init__(self, value):
        validated = Manifest.model_validate(value)
        if validated.schema_version != 1 or {item.id for item in validated.upstreams} != set(
            UPSTREAM_IDS
        ):
            raise ValueError("manifest must contain both fixed upstream IDs exactly once")
        nodes = {item.id: item.url for item in validated.upstreams}
        if len(set(nodes.values())) != 2:
            raise ValueError("upstream endpoints must be distinct")
        self._endpoints = MappingProxyType(dict(sorted(nodes.items())))
        canonical = json.dumps(
            {
                "schema_version": 1,
                "upstreams": [{"id": name, "url": url} for name, url in self._endpoints.items()],
            },
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        self._sha256 = hashlib.sha256(canonical).hexdigest()

    @property
    def endpoints(self):
        return self._endpoints

    @property
    def sha256(self):
        return self._sha256

    @classmethod
    def from_manifest(cls, path: Path):
        path = Path(path).absolute()
        if path.resolve() != path or path.is_symlink():
            raise ValueError("redirected manifest path")
        before = path.lstat()
        if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1 or before.st_size > 4096:
            raise ValueError("manifest must be a bounded single-link regular file")
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(descriptor, "rb") as stream:
            opened = os.fstat(stream.fileno())
            if (
                not stat.S_ISREG(opened.st_mode)
                or opened.st_nlink != 1
                or (opened.st_dev, opened.st_ino) != (before.st_dev, before.st_ino)
            ):
                raise ValueError("manifest changed while opening")
            content = stream.read(4097)
        if len(content) > 4096:
            raise ValueError("manifest is oversized")
        return cls(strict_json(content))


class EchoRequest(StrictModel):
    message: str

    @field_validator("message")
    @classmethod
    def bounded_message(cls, value):
        if len(value.encode("utf-8")) > 512:
            raise ValueError("message exceeds 512 UTF-8 bytes")
        return value


class Health(StrictModel):
    status: str
    upstream_id: str
    generation_id: str = Field(pattern=r"^[a-f0-9]{32}$")
    pid: int = Field(gt=0)

    @field_validator("status")
    @classmethod
    def ready(cls, value):
        if value != "ready":
            raise ValueError("upstream is not ready")
        return value
