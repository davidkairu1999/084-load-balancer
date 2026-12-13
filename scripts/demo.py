"""Observe three independent HTTP processes and retain partial failure/cleanup evidence."""

import asyncio
import hashlib
import json
import os
import platform
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx

NAMES = ("upstream-a", "upstream-b")
MAX_LOG_BYTES = 100000


def guarded(path, root, *, directory=False):
    path = Path(path)
    if path.is_symlink() or path.resolve() != path or not path.is_relative_to(root):
        raise ValueError("redirected demonstration path")
    if path.exists():
        info = path.stat()
        if directory:
            if not stat.S_ISDIR(info.st_mode):
                raise ValueError("expected owned directory")
        elif not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
            raise ValueError("expected single-link regular output")
    return path


def encoded(value):
    return (
        json.dumps(value, sort_keys=True, separators=(",", ":"), allow_nan=False).encode() + b"\n"
    )


def atomic(path, data, root):
    guarded(path, root)
    guarded(path.parent, root, directory=True)
    descriptor, name = tempfile.mkstemp(prefix=".receipt-", dir=path.parent)
    temporary = Path(name)
    try:
        with os.fdopen(descriptor, "wb") as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        guarded(path, root)
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


async def request(client, method, url, **kwargs):
    started = time.monotonic()
    async with asyncio.timeout(2):
        async with client.stream(method, url, **kwargs) as response:
            body = bytearray()
            async for chunk in response.aiter_raw():
                if len(body) + len(chunk) > 32768:
                    raise AssertionError("demo response bound exceeded")
                body.extend(chunk)
            return {
                "status": response.status_code,
                "body": json.loads(body),
                "headers": {
                    key: value
                    for key, value in response.headers.items()
                    if key in {"connection", "x-upstream-hop", "x-upstream-end", "via"}
                },
                "elapsed_seconds": round(time.monotonic() - started, 6),
            }


class Lab:
    def __init__(self, work):
        self.work, self.children, self.logs = work, [], []
        self.urls, self.current, self.generations = {}, {}, {}
        self.ports, self.processes = set(), []
        self.client = httpx.AsyncClient(
            trust_env=False,
            follow_redirects=False,
            timeout=1,
            headers={"Accept-Encoding": "identity"},
        )

    async def start(self, name, manifest=None):
        generation = self.generations.get(name, 0) + 1
        self.generations[name] = generation
        previous_port = int(self.urls[name].rsplit(":", 1)[1]) if name in self.urls else 0
        with socket.socket() as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("127.0.0.1", previous_port))
            listener.listen(32)
            port = listener.getsockname()[1]
            self.ports.add(port)
            self.urls[name] = f"http://127.0.0.1:{port}"
            arguments = [sys.executable, "-I", "-m", "flowbalancer"]
            if name == "proxy":
                arguments += ["proxy", "--upstreams", str(manifest)]
            else:
                arguments += ["upstream", "--upstream-id", name, "--slow-ms", "1000"]
            arguments += ["--fd", str(listener.fileno())]
            log = guarded(self.work / f"{name}-{generation}.log", self.work).open("w")
            self.logs.append(log)
            child = subprocess.Popen(
                arguments,
                cwd=self.work,
                stdout=log,
                stderr=log,
                pass_fds=(listener.fileno(),),
                start_new_session=False,
            )
        self.children.append(child)
        self.current[name] = child
        observation = {"name": name, "pid": child.pid, "url": self.urls[name]}
        self.processes.append(observation)
        async with asyncio.timeout(12):
            while True:
                if child.poll() is not None:
                    raise AssertionError(f"owned {name} exited before readiness")
                try:
                    result = await request(self.client, "GET", self.urls[name] + "/health")
                    if result["status"] == 200:
                        health = result["body"]
                        assert health["pid"] == child.pid and health["status"] == "ready"
                        if name != "proxy":
                            assert health["upstream_id"] == name
                        observation["generation_id"] = health["generation_id"]
                        return health
                except httpx.HTTPError:
                    pass
                await asyncio.sleep(0.025)

    @staticmethod
    def stop(child):
        if child.poll() is None:
            child.terminate()
            try:
                child.wait(timeout=4)
            except subprocess.TimeoutExpired:
                child.kill()
                child.wait(timeout=3)
        assert child.poll() is not None

    def stop_name(self, name):
        child = self.current[name]
        self.stop(child)
        return {"name": name, "pid": child.pid, "exit_code": child.returncode}

    async def wait_health_set(self, expected):
        async with asyncio.timeout(8):
            while True:
                result = await request(self.client, "GET", self.urls["proxy"] + "/stats")
                assert result["status"] == 200
                state = result["body"]
                healthy = {name for name, node in state["upstreams"].items() if node["healthy"]}
                if healthy == set(expected):
                    return {
                        "healthy": sorted(healthy),
                        "upstreams": {
                            name: {
                                key: node[key]
                                for key in (
                                    "healthy",
                                    "generation_id",
                                    "pid",
                                    "probe_failures",
                                    "recoveries",
                                )
                            }
                            for name, node in state["upstreams"].items()
                        },
                    }
                await asyncio.sleep(0.025)

    def close(self):
        errors = []
        for child in reversed(self.children):
            try:
                self.stop(child)
            except Exception as error:
                errors.append(type(error).__name__)
        for stream in self.logs:
            try:
                stream.close()
            except OSError as error:
                errors.append(type(error).__name__)
        listeners_closed = True
        for port in self.ports:
            with socket.socket() as probe:
                probe.settimeout(0.2)
                listeners_closed &= probe.connect_ex(("127.0.0.1", port)) != 0
        return {
            "owned_processes_exited": all(child.poll() is not None for child in self.children),
            "owned_listeners_closed": listeners_closed,
            "owned_log_descriptors_closed": all(stream.closed for stream in self.logs),
            "http_client_closed": self.client.is_closed,
            "all_cleanup_attempts_succeeded": not errors,
        }


async def exercise(lab, result, persist):
    checks = result["checks"]

    def stage(name):
        result["stage"] = name
        persist()

    try:
        stage("startup")
        initial = result["initial_health"] = {}
        for name in NAMES:
            initial[name] = await lab.start(name)
        manifest = guarded(lab.work / "upstreams.json", lab.work)
        manifest.write_bytes(
            encoded(
                {
                    "schema_version": 1,
                    "upstreams": [{"id": name, "url": lab.urls[name]} for name in NAMES],
                }
            )
        )
        initial["proxy"] = await lab.start("proxy", manifest)
        assert len({item["pid"] for item in initial.values()}) == 3
        assert len({item["generation_id"] for item in initial.values()}) == 3
        assert set(initial["proxy"]["healthy_upstreams"]) == set(NAMES)
        checks["three_independent_processes"] = True
        base = lab.urls["proxy"]

        stage("round_robin")
        distribution = result["distribution"] = []
        for _ in range(8):
            response = await request(lab.client, "GET", base + "/v1/echo")
            distribution.append(
                {
                    "status": response["status"],
                    **{
                        key: response["body"].get(key)
                        for key in ("upstream_id", "generation_id", "pid")
                    },
                }
            )
        assert [row["upstream_id"] for row in distribution] == list(NAMES) * 4
        assert all(
            row["status"] == 200 and row["pid"] == initial[row["upstream_id"]]["pid"]
            for row in distribution
        )
        checks["actual_round_robin_distribution"] = True

        stage("bidirectional_headers_and_body")
        body = b'{"message":"synthetic forwarding proof"}'
        result["header_forwarding"] = response = await request(
            lab.client,
            "POST",
            base + "/v1/echo",
            content=body,
            headers={
                "Content-Type": "application/json",
                "Connection": "X-Client-Hop",
                "X-Client-Hop": "remove-me",
                "X-Client-End": "retained",
                "X-Forwarded-For": "synthetic-spoof",
            },
        )
        assert response["status"] == 200
        payload = response["body"]
        assert payload["body_sha256"] == hashlib.sha256(body).hexdigest()
        assert payload["message"] == "synthetic forwarding proof"
        assert payload["observed_headers"]["x-client-hop"] is None
        assert payload["observed_headers"]["x-client-end"] == "retained"
        assert payload["observed_headers"]["x-forwarded-for"] is None
        assert response["headers"]["x-upstream-end"] == "retained"
        assert "x-upstream-hop" not in response["headers"]
        assert "connection" not in response["headers"]
        checks["request_response_hop_headers_removed"] = True
        checks["post_body_forwarded_unchanged"] = True

        stage("slow_upstream_timeout")
        result["timeout"] = response = await request(lab.client, "GET", base + "/v1/slow")
        assert response["status"] == 504
        assert response["body"]["error"]["code"] == "request_timeout"
        assert response["body"]["error"]["upstream_id"] in NAMES
        assert response["elapsed_seconds"] < 1.5
        checks["actual_slow_upstream_deadline"] = True
        await lab.wait_health_set(NAMES)

        stage("upstream_failure")
        result["stopped_b"] = lab.stop_name("upstream-b")
        result["removed_b"] = await lab.wait_health_set(("upstream-a",))
        survivors = result["survivor_responses"] = []
        for _ in range(4):
            response = await request(lab.client, "GET", base + "/v1/echo")
            survivors.append(
                {"status": response["status"], "upstream_id": response["body"].get("upstream_id")}
            )
        assert all(row == {"status": 200, "upstream_id": "upstream-a"} for row in survivors)
        checks["health_removal_and_survivor_service"] = True

        stage("upstream_recovery")
        result["restart_b"] = restarted = await lab.start("upstream-b")
        assert restarted["pid"] != initial["upstream-b"]["pid"]
        assert restarted["generation_id"] != initial["upstream-b"]["generation_id"]
        result["recovered"] = await lab.wait_health_set(NAMES)
        recovered = result["recovery_responses"] = []
        for _ in range(4):
            response = await request(lab.client, "GET", base + "/v1/echo")
            recovered.append(
                {
                    "status": response["status"],
                    "upstream_id": response["body"].get("upstream_id"),
                    "generation_id": response["body"].get("generation_id"),
                }
            )
        assert {row["upstream_id"] for row in recovered} == set(NAMES)
        assert all(row["status"] == 200 for row in recovered)
        assert all(
            row["generation_id"] == restarted["generation_id"]
            for row in recovered
            if row["upstream_id"] == "upstream-b"
        )
        checks["automatic_re_admission_after_restart"] = True

        stage("all_unavailable")
        result["stopped_final"] = [lab.stop_name(name) for name in NAMES]
        result["none_healthy"] = await lab.wait_health_set(())
        result["unavailable"] = response = await request(lab.client, "GET", base + "/v1/echo")
        assert response["status"] == 503
        assert response["body"]["error"]["code"] == "no_healthy_upstreams"
        checks["all_unavailable_is_explicit_503"] = True
        result["final_stats"] = (await request(lab.client, "GET", base + "/stats"))["body"]
        stats = result["final_stats"]
        assert stats["inflight"] == 0 and stats["received"] == sum(stats["outcomes"].values())
        assert stats["outcomes"]["completed"] == 17 and stats["outcomes"]["timeout"] == 1
        assert stats["outcomes"]["no_healthy"] == 1
        checks["actual_counter_conservation"] = True
        stage("scenarios_passed")
        assert len(checks) == 9 and all(checks.values())
    finally:
        await lab.client.aclose()


def main():
    root = Path.cwd().resolve()
    scratch = guarded(root / ".scratch", root, directory=True)
    evidence = guarded(
        Path(os.environ.get("PROJECT100_EVIDENCE_DIR", str(root / "evidence"))),
        root,
        directory=True,
    )
    scratch.mkdir(exist_ok=True)
    evidence.mkdir(exist_ok=True)
    destination = guarded(evidence / "runtime.json", root)
    logs = guarded(evidence / "runtime-logs", root, directory=True)
    logs.mkdir(exist_ok=True)
    result = {
        "status": "FAIL",
        "python": platform.python_version(),
        "platform": platform.platform(),
        "runtime_kind": "two independent upstream processes plus reverse proxy; actual HTTP",
        "configuration": {
            "routing": "round_robin",
            "request_timeout_ms": 500,
            "probe_timeout_ms": 200,
            "health_interval_ms": 200,
            "upstream_slow_ms": 1000,
            "max_admitted": 8,
        },
        "checks": {},
    }
    started, temporary = time.monotonic(), None
    previous = {}

    def persist():
        atomic(destination, encoded(result), root)

    def interrupted(signum, _frame):
        raise InterruptedError(f"owned demonstration interrupted by signal {signum}")

    for sig in (signal.SIGINT, signal.SIGTERM):
        previous[sig] = signal.signal(sig, interrupted)
    persist()
    try:
        with tempfile.TemporaryDirectory(prefix="proxy-runtime-", dir=scratch) as directory:
            temporary = Path(directory)
            lab = Lab(temporary)
            try:
                asyncio.run(exercise(lab, result, persist))
                result["status"] = "PASS"
            finally:
                for sig in previous:
                    signal.signal(sig, signal.SIG_IGN)
                result["cleanup"] = lab.close()
                result["processes"] = lab.processes
                result["retained_child_logs"] = {}
                for path in sorted(temporary.glob("*.log")):
                    size = path.stat().st_size
                    with path.open("rb") as stream:
                        content = stream.read(MAX_LOG_BYTES)
                    atomic(guarded(logs / path.name, root), content, root)
                    result["retained_child_logs"][path.name] = {
                        "sha256": hashlib.sha256(content).hexdigest(),
                        "retained_bytes": len(content),
                        "observed_bytes": size,
                        "truncated": size > len(content),
                    }
    except BaseException as error:
        result["status"] = "FAIL"
        result["failure"] = {"type": type(error).__name__, "message": str(error)[:300]}
        raise
    finally:
        result.setdefault("cleanup", {})["owned_temporary_state_removed"] = (
            temporary is None or not temporary.exists()
        )
        if not all(result["cleanup"].values()):
            result["status"] = "FAIL"
        result["observed_seconds"] = round(time.monotonic() - started, 6)
        if len(encoded(result)) > 16000:
            result["status"] = "FAIL"
            result["receipt_size_limit_exceeded"] = True
        persist()
        for sig, handler in previous.items():
            signal.signal(sig, handler)
        sys.stdout.write(encoded(result).decode())
    if result["status"] != "PASS":
        raise RuntimeError("genuine proxy demonstration or cleanup failed")


if __name__ == "__main__":
    main()
