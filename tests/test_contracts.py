import concurrent.futures
import os

import pytest

from flowbalancer.headers import HOP, sanitize
from flowbalancer.models import Health, Membership, strict_json
from flowbalancer.pool import Pool


def membership():
    return Membership(
        {
            "schema_version": 1,
            "upstreams": [
                {"id": "upstream-a", "url": "http://127.0.0.1:18041"},
                {"id": "upstream-b", "url": "http://127.0.0.1:18042"},
            ],
        }
    )


def health(name, generation="a" * 32):
    return Health(status="ready", upstream_id=name, generation_id=generation, pid=123)


def ready_pool():
    pool = Pool(membership())
    for name in membership().endpoints:
        pool.probe_result(name, pool.begin_probe(name), health=health(name))
    return pool


def test_request_and_response_connection_nominations_case_and_duplicates():
    headers = [
        (b"Connection", b"X-First, KEEP-ALIVE"),
        (b"connection", b"x-second"),
        (b"X-First", b"remove"),
        (b"x-FIRST", b"also remove"),
        (b"X-Second", b"remove"),
        (b"X-End", b"retain"),
        (b"Set-Cookie", b"a=1"),
        (b"Set-Cookie", b"b=2"),
    ]
    for request in (False, True):
        result = sanitize(headers, request=request)
        assert (b"x-end", b"retain") in result
        assert [value for name, value in result if name == b"set-cookie"] == [b"a=1", b"b=2"]
        assert not any(name in {b"connection", b"x-first", b"x-second"} for name, _ in result)


def test_known_hop_headers_and_transport_specific_fields_are_removed():
    headers = [(name, b"x") for name in HOP if name != b"connection"]
    headers += [
        (b"Host", b"evil.example"),
        (b"Content-Length", b"99"),
        (b"Accept-Encoding", b"gzip"),
        (b"Forwarded", b"for=spoofed"),
        (b"X-Forwarded-For", b"spoofed"),
        (b"Via", b"fake"),
    ]
    assert sanitize(headers, request=True) == [(b"via", b"1.1 flowbalancer")]


@pytest.mark.parametrize(
    "headers",
    [
        [(b"Bad Name", b"x")],
        [(b"x", b"a\rb")],
        [(b"connection", b"valid,,invalid")],
        [(b"connection", b'"invalid"')],
        [(b"x", b"x" * 2049)],
        [(b"x", b"x")] * 65,
        [(f"x{i}".encode(), b"x" * 2048) for i in range(4)],
    ],
)
def test_header_bounds_and_invalid_tokens(headers):
    with pytest.raises(ValueError):
        sanitize(headers)


def test_round_robin_health_removal_recovery_and_no_healthy():
    pool = ready_pool()
    assert [pool.select()[0] for _ in range(8)] == ["upstream-a", "upstream-b"] * 4
    token = pool.begin_probe("upstream-b")
    pool.probe_result("upstream-b", token, error="test_failure")
    assert [pool.select()[0] for _ in range(3)] == ["upstream-a"] * 3
    pool.probe_result(
        "upstream-b", pool.begin_probe("upstream-b"), health=health("upstream-b", "b" * 32)
    )
    assert {pool.select()[0] for _ in range(2)} == {"upstream-a", "upstream-b"}
    assert pool.snapshot()["upstreams"]["upstream-b"]["recoveries"] == 1
    for name in membership().endpoints:
        pool.probe_result(name, pool.begin_probe(name), error="down")
    assert pool.select() is None


def test_stale_probe_cannot_override_new_failure_or_old_request_new_generation():
    pool = ready_pool()
    name, _url, epoch = pool.select()
    stale_probe = pool.begin_probe(name)
    pool.forward_result(name, epoch, error="connection_failed")
    assert not pool.probe_result(name, stale_probe, health=health(name))
    assert not pool.snapshot()["upstreams"][name]["healthy"]
    pool.probe_result(name, pool.begin_probe(name), health=health(name, "b" * 32))
    pool.forward_result(name, epoch, error="old_request_failed")
    assert pool.snapshot()["upstreams"][name]["healthy"]
    assert pool.snapshot()["upstreams"][name]["generation_id"] == "b" * 32


def test_cancellation_is_counted_without_removing_healthy_service():
    pool = ready_pool()
    name, _, epoch = pool.select()
    pool.forward_result(name, epoch, error="cancelled")
    assert pool.snapshot()["upstreams"][name]["healthy"]
    pool.invalidate(name, epoch, "request_timeout")
    assert not pool.snapshot()["upstreams"][name]["healthy"]


def test_admission_exact_once_and_concurrent_selection():
    pool = ready_pool()
    leases = [pool.admit() for _ in range(8)]
    assert pool.admit() is None
    for lease in leases:
        pool.finish(lease, "completed")
    with pytest.raises(ValueError):
        pool.finish(leases[0], "completed")
    state = pool.snapshot()
    assert state["inflight"] == 0
    assert state["received"] == sum(state["outcomes"].values()) == 9
    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as executor:
        choices = list(executor.map(lambda _: pool.select()[0], range(100)))
    assert choices.count("upstream-a") == choices.count("upstream-b") == 50


@pytest.mark.parametrize(
    "url",
    [
        "http://example.com:80",
        "http://localhost:80",
        "https://127.0.0.1:80",
        "http://127.0.0.1:0",
        "http://127.0.0.1:65536",
        "http://u:p@127.0.0.1:80",
        "http://127.0.0.1:80/x",
        "http://127.0.0.1:80?x",
        "http://127.0.0.1:80\n",
    ],
)
def test_fixed_endpoint_authority(url):
    with pytest.raises(ValueError):
        Membership(
            {
                "schema_version": 1,
                "upstreams": [
                    {"id": "upstream-a", "url": url},
                    {"id": "upstream-b", "url": "http://127.0.0.1:18042"},
                ],
            }
        )


@pytest.mark.parametrize(
    "raw", [b'{"x":1,"x":2}', b'{"x":NaN}', b'{"x":1e999}', b"[" * 1500 + b"0" + b"]" * 1500]
)
def test_strict_json_portable_rejection(raw):
    with pytest.raises(ValueError):
        strict_json(raw)


def test_manifest_rejects_fifo_hardlink_symlink_and_oversize(tmp_path):
    path = tmp_path / "manifest.json"
    os.mkfifo(path)
    with pytest.raises(ValueError):
        Membership.from_manifest(path)
    path.unlink()
    path.write_bytes(b"x" * 4097)
    with pytest.raises(ValueError):
        Membership.from_manifest(path)
    path.write_text("{}")
    link = tmp_path / "link"
    link.symlink_to(path)
    with pytest.raises(ValueError):
        Membership.from_manifest(link)
    link.unlink()
    os.link(path, link)
    with pytest.raises(ValueError):
        Membership.from_manifest(path)
