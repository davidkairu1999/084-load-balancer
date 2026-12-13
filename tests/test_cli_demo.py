import hashlib
import json
import os
import socket

import pytest

from flowbalancer.__main__ import checked_fd, main
from scripts import demo


def test_owned_loopback_fd_duplicate_and_invalid_fd_types():
    with socket.socket() as original:
        original.bind(("127.0.0.1", 0))
        duplicate = checked_fd(original.fileno())
        assert duplicate.getsockname() == original.getsockname()
        duplicate.close()
        os.fstat(original.fileno())
    for fd in (True, -1, 0, 1, 2, "3"):
        with pytest.raises(ValueError):
            checked_fd(fd)
    read, write = os.pipe()
    try:
        with pytest.raises(OSError):
            checked_fd(read)
        os.fstat(read)
    finally:
        os.close(read)
        os.close(write)


@pytest.mark.parametrize("kind", ["unbound", "wildcard", "udp"])
def test_wrong_socket_endpoint_rejected(kind):
    with socket.socket(type=socket.SOCK_DGRAM if kind == "udp" else socket.SOCK_STREAM) as sock:
        if kind != "unbound":
            sock.bind(("0.0.0.0" if kind == "wildcard" else "127.0.0.1", 0))
        with pytest.raises(ValueError):
            checked_fd(sock.fileno())


def test_cli_server_settings_and_self_target_rejection(monkeypatch, tmp_path, capsys):
    captured = {}
    monkeypatch.setattr("flowbalancer.__main__.uvicorn.run", lambda _app, **kw: captured.update(kw))
    assert main(["upstream", "--upstream-id", "upstream-a", "--port", "18041"]) == 0
    assert (captured["loop"], captured["http"], captured["ws"]) == ("asyncio", "h11", "none")
    assert captured["host"] == "127.0.0.1" and captured["workers"] == 1
    manifest = tmp_path / "upstreams.json"
    manifest.write_text(
        json.dumps(
            {
                "schema_version": 1,
                "upstreams": [
                    {"id": "upstream-a", "url": "http://127.0.0.1:18041"},
                    {"id": "upstream-b", "url": "http://127.0.0.1:18042"},
                ],
            }
        )
    )
    assert main(["proxy", "--upstreams", str(manifest), "--port", "18041"]) == 2
    assert json.loads(capsys.readouterr().err)["error"]["code"] == "invalid_configuration"


def test_demo_guard_and_atomic_receipt(tmp_path):
    destination = tmp_path / "receipt.json"
    demo.atomic(destination, b"first", tmp_path)
    demo.atomic(destination, b"second", tmp_path)
    assert destination.read_bytes() == b"second"
    link = tmp_path / "linked"
    link.symlink_to(destination)
    with pytest.raises(ValueError):
        demo.atomic(link, b"unsafe", tmp_path)
    link.unlink()
    os.link(destination, link)
    with pytest.raises(ValueError):
        demo.atomic(destination, b"unsafe", tmp_path)
    assert destination.read_bytes() == b"second"


def test_demo_partial_failure_and_bounded_log_hash_are_retained(monkeypatch, tmp_path, capsys):
    """Protocol-only harness fault; no real process or success evidence is produced."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("PROJECT100_EVIDENCE_DIR", raising=False)

    class FakeLab:
        def __init__(self, work):
            self.work = work
            self.processes = []

        def close(self):
            return {"owned_processes_exited": True, "owned_listeners_closed": True}

    async def failure(lab, result, persist):
        result["checks"]["protocol_fixture_observed"] = True
        (lab.work / "fixture.log").write_bytes(b"x" * 100005)
        persist()
        raise RuntimeError("injected demonstration failure")

    monkeypatch.setattr(demo, "Lab", FakeLab)
    monkeypatch.setattr(demo, "exercise", failure)
    with pytest.raises(RuntimeError, match="injected demonstration failure"):
        demo.main()
    raw = (tmp_path / "evidence/runtime.json").read_bytes()
    assert capsys.readouterr().out.encode() == raw
    result = json.loads(raw)
    assert result["status"] == "FAIL" and result["checks"]["protocol_fixture_observed"]
    assert result["cleanup"]["owned_temporary_state_removed"]
    retained = (tmp_path / "evidence/runtime-logs/fixture.log").read_bytes()
    assert len(retained) == 100000
    evidence = result["retained_child_logs"]["fixture.log"]
    assert evidence["truncated"] and evidence["observed_bytes"] == 100005
    assert evidence["sha256"] == hashlib.sha256(retained).hexdigest()
