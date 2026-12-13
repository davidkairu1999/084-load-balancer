import asyncio
import hashlib
import json

import httpx
import pytest

from flowbalancer.models import Membership
from flowbalancer.proxy import Engine, Gateway, create_proxy
from flowbalancer.upstream import create_upstream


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


class PairTransport(httpx.AsyncBaseTransport):
    def __init__(self):
        self.enabled = {18041: True, 18042: True}
        self.transports = {
            18041 + index: httpx.ASGITransport(create_upstream(name, slow_ms=200))
            for index, name in enumerate(("upstream-a", "upstream-b"))
        }
        self.calls = []

    async def handle_async_request(self, request):
        self.calls.append((request.url.port, request.url.path))
        if not self.enabled[request.url.port]:
            raise httpx.ConnectError("synthetic transport outage", request=request)
        return await self.transports[request.url.port].handle_async_request(request)

    async def aclose(self):
        for transport in self.transports.values():
            await transport.aclose()


def test_asgi_distribution_real_forwarded_bytes_headers_and_recovery():
    async def run():
        transport = PairTransport()
        app = create_proxy(membership(), transport=transport, health_interval_ms=2000)
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app), base_url="http://127.0.0.1:18040"
            ) as client,
        ):
            actual = [(await client.get("/v1/echo")).json()["upstream_id"] for _ in range(4)]
            assert actual == ["upstream-a", "upstream-b"] * 2
            body = b'{"message":"fictional bytes"}'
            result = await client.post(
                "/v1/echo",
                content=body,
                headers={
                    "content-type": "application/json",
                    "Connection": "X-Client-Hop",
                    "X-Client-Hop": "remove",
                    "X-Client-End": "retain",
                    "X-Forwarded-For": "spoof",
                },
            )
            assert result.json()["body_sha256"] == hashlib.sha256(body).hexdigest()
            assert result.json()["message"] == "fictional bytes"
            observed = result.json()["observed_headers"]
            assert observed["x-client-hop"] is None and observed["x-forwarded-for"] is None
            assert observed["x-client-end"] == "retain"
            assert result.headers["x-upstream-end"] == "retained"
            assert "x-upstream-hop" not in result.headers and "connection" not in result.headers
            transport.enabled[18042] = False
            await app.state.engine.probe_all()
            assert (await client.get("/v1/echo")).json()["upstream_id"] == "upstream-a"
            transport.enabled[18042] = True
            await app.state.engine.probe_all()
            assert {((await client.get("/v1/echo")).json()["upstream_id"]) for _ in range(2)} == {
                "upstream-a",
                "upstream-b",
            }
            transport.enabled[18041] = transport.enabled[18042] = False
            await app.state.engine.probe_all()
            before = len(transport.calls)
            response = await client.get("/v1/echo")
            assert response.status_code == 503
            assert response.json()["error"]["code"] == "no_healthy_upstreams"
            assert len(transport.calls) == before
            stats = (await client.get("/stats")).json()
            assert stats["inflight"] == 0
            assert stats["received"] == sum(stats["outcomes"].values())
        assert app.state.engine.client is None and app.state.engine.monitor is None

    asyncio.run(run())


def test_slow_upstream_absolute_timeout_removes_only_selected_without_retry():
    async def run():
        transport = PairTransport()
        app = create_proxy(
            membership(), transport=transport, request_timeout_ms=50, health_interval_ms=2000
        )
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app), base_url="http://127.0.0.1:18040"
            ) as client,
        ):
            response = await client.get("/v1/slow")
            assert response.status_code == 504
            assert response.json()["error"]["upstream_id"] == "upstream-a"
            assert [call for call in transport.calls if call[1] == "/v1/slow"] == [
                (18041, "/v1/slow")
            ]
            snapshot = app.state.engine.pool.snapshot()
            assert not snapshot["upstreams"]["upstream-a"]["healthy"]
            assert snapshot["upstreams"]["upstream-b"]["healthy"]
            assert snapshot["outcomes"]["timeout"] == 1 and snapshot["inflight"] == 0

    asyncio.run(run())


@pytest.mark.parametrize(
    "method,path,body,status",
    [
        ("CONNECT", "/v1/echo", b"", 405),
        ("TRACE", "/v1/echo", b"", 405),
        ("POST", "/v1/slow", b"", 405),
        ("GET", "/http://example.com", b"", 404),
        ("GET", "/v1/echo?url=http://example.com", b"", 400),
        ("GET", "/v1/echo", b"x", 400),
        ("POST", "/v1/echo", b"x" * 4097, 413),
    ],
)
def test_narrow_request_contract_never_forwards_rejected_inputs(method, path, body, status):
    async def run():
        transport = PairTransport()
        app = create_proxy(membership(), transport=transport, health_interval_ms=2000)
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app), base_url="http://127.0.0.1:18040"
            ) as client,
        ):
            before = len(transport.calls)
            assert (await client.request(method, path, content=body)).status_code == status
            assert len(transport.calls) == before

    asyncio.run(run())


class Chunks(httpx.AsyncByteStream):
    def __init__(self, chunks, delay=0):
        self.chunks, self.delay, self.closed = chunks, delay, False

    async def __aiter__(self):
        for chunk in self.chunks:
            if self.delay:
                await asyncio.sleep(self.delay)
            yield chunk

    async def aclose(self):
        self.closed = True


def test_slow_response_drip_closes_stream_at_overall_deadline():
    async def run():
        stream = Chunks([b"x"] * 1000, delay=0.01)

        def handle(request):
            if request.url.path == "/health":
                name = "upstream-a" if request.url.port == 18041 else "upstream-b"
                body = json.dumps(
                    {"status": "ready", "upstream_id": name, "generation_id": "a" * 32, "pid": 123}
                ).encode()
                return httpx.Response(
                    200, headers={"content-type": "application/json"}, stream=Chunks([body])
                )
            return httpx.Response(200, stream=stream)

        app = create_proxy(
            membership(),
            transport=httpx.MockTransport(handle),
            request_timeout_ms=50,
            health_interval_ms=2000,
        )
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app), base_url="http://127.0.0.1:18040"
            ) as client,
        ):
            assert (await client.get("/v1/echo")).status_code == 504
            assert stream.closed

    asyncio.run(run())


def test_blocked_terminal_send_counts_timeout_and_releases_admission():
    async def run():
        engine = Engine(membership(), request_timeout_ms=50)

        async def forward(*_args):
            return 200, b"ok", []

        engine.forward = forward
        gateway = Gateway(None, engine=engine)
        first = True
        sent = []

        async def receive():
            nonlocal first
            if first:
                first = False
                return {"type": "http.request", "body": b"", "more_body": False}
            await asyncio.Future()

        async def send(event):
            sent.append(event)
            if event["type"] == "http.response.body":
                await asyncio.Future()

        await asyncio.wait_for(
            gateway(
                {
                    "type": "http",
                    "path": "/v1/echo",
                    "method": "GET",
                    "headers": [],
                    "query_string": b"",
                },
                receive,
                send,
            ),
            0.5,
        )
        stats = engine.pool.snapshot()
        assert stats["inflight"] == 0 and stats["outcomes"]["timeout"] == 1
        assert stats["outcomes"]["completed"] == 0
        assert len([event for event in sent if event["type"] == "http.response.start"]) == 1

    asyncio.run(run())


def test_upload_timeout_and_disconnect_release_slots():
    async def run():
        engine = Engine(membership(), request_timeout_ms=50)
        gateway = Gateway(None, engine=engine)
        sent = []

        async def empty_frames():
            return {"type": "http.request", "body": b"", "more_body": True}

        async def send(event):
            sent.append(event)

        scope = {"type": "http", "path": "/v1/echo", "method": "GET", "headers": []}
        await asyncio.wait_for(gateway(scope.copy(), empty_frames, send), 0.5)
        assert sent[0]["status"] == 408

        async def disconnected():
            return {"type": "http.disconnect"}

        await gateway(scope.copy(), disconnected, send)
        stats = engine.pool.snapshot()
        assert stats["inflight"] == 0
        assert stats["outcomes"]["disconnected"] == stats["outcomes"]["timeout"] == 1

    asyncio.run(run())


@pytest.mark.parametrize("kind", ["oversized", "gzip", "redirect", "server_error", "headers"])
def test_invalid_upstream_response_is_502_and_not_retried(kind):
    async def run():
        calls = []
        stream = Chunks([b"x" * 16385 if kind == "oversized" else b"{}"])

        def handle(request):
            if request.url.path == "/health":
                name = "upstream-a" if request.url.port == 18041 else "upstream-b"
                return httpx.Response(
                    200,
                    headers={"content-type": "application/json"},
                    stream=Chunks(
                        [
                            json.dumps(
                                {
                                    "status": "ready",
                                    "upstream_id": name,
                                    "generation_id": "a" * 32,
                                    "pid": 123,
                                }
                            ).encode()
                        ]
                    ),
                )
            calls.append(request.url.port)
            status = 302 if kind == "redirect" else 500 if kind == "server_error" else 200
            headers = {"content-encoding": "gzip"} if kind == "gzip" else {}
            if kind == "headers":
                headers["x-large"] = "x" * 2049
            return httpx.Response(status, headers=headers, stream=stream)

        app = create_proxy(
            membership(), transport=httpx.MockTransport(handle), health_interval_ms=2000
        )
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app), base_url="http://127.0.0.1:18040"
            ) as client,
        ):
            response = await client.get("/v1/echo")
            assert response.status_code == 502
            assert response.json()["error"]["code"] == "upstream_protocol"
            assert calls == [18041] and stream.closed
            assert not app.state.engine.pool.snapshot()["upstreams"]["upstream-a"]["healthy"]

    asyncio.run(run())


def test_wrong_health_identity_never_admitted_and_application_422_is_forwarded():
    async def run():
        transport = PairTransport()
        app = create_proxy(membership(), transport=transport, health_interval_ms=2000)
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app), base_url="http://127.0.0.1:18040"
            ) as client,
        ):
            response = await client.post("/v1/echo", json={"message": True})
            assert response.status_code == 422
            assert app.state.engine.pool.snapshot()["upstreams"]["upstream-a"]["healthy"]
            with pytest.raises(RuntimeError):
                await app.state.engine.start()
        wrong = {"status": "ready", "upstream_id": "other", "generation_id": "a" * 32, "pid": 123}
        engine = Engine(
            membership(),
            transport=httpx.MockTransport(
                lambda _request: httpx.Response(
                    200,
                    headers={"content-type": "application/json"},
                    stream=Chunks([json.dumps(wrong).encode()]),
                )
            ),
        )
        await engine.start()
        try:
            assert engine.pool.select() is None
        finally:
            await engine.close()

    asyncio.run(run())


def test_eight_active_requests_reject_ninth_then_cancel_without_leaks():
    async def run():
        engine = Engine(membership(), request_timeout_ms=2000)
        entered = 0
        all_entered = asyncio.Event()
        cancelled = 0

        async def forward(*_args):
            nonlocal entered, cancelled
            entered += 1
            if entered == 8:
                all_entered.set()
            try:
                await asyncio.Future()
            finally:
                cancelled += 1

        engine.forward = forward
        gateway = Gateway(None, engine=engine)

        async def call(sent):
            first = True

            async def receive():
                nonlocal first
                if first:
                    first = False
                    return {"type": "http.request", "body": b"", "more_body": False}
                await asyncio.Future()

            async def send(event):
                sent.append(event)

            await gateway(
                {"type": "http", "path": "/v1/echo", "method": "GET", "headers": []}, receive, send
            )

        tasks = [asyncio.create_task(call([])) for _ in range(8)]
        await asyncio.wait_for(all_entered.wait(), 0.5)
        sent = []
        await call(sent)
        assert sent[0]["status"] == 503
        assert json.loads(sent[1]["body"])["error"]["code"] == "proxy_busy"
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        assert cancelled == 8
        snapshot = engine.pool.snapshot()
        assert snapshot["inflight"] == 0
        assert snapshot["outcomes"]["disconnected"] == 8 and snapshot["outcomes"]["busy"] == 1
        assert snapshot["received"] == sum(snapshot["outcomes"].values())
        assert not [task for task in asyncio.all_tasks() if task is not asyncio.current_task()]

    asyncio.run(run())


def test_client_disconnect_during_forward_cancels_and_releases():
    async def run():
        engine = Engine(membership())
        entered, stopped = asyncio.Event(), asyncio.Event()

        async def forward(*_args):
            entered.set()
            try:
                await asyncio.Future()
            finally:
                stopped.set()

        engine.forward = forward
        first = True

        async def receive():
            nonlocal first
            if first:
                first = False
                return {"type": "http.request", "body": b""}
            await entered.wait()
            return {"type": "http.disconnect"}

        async def send(_event):
            raise AssertionError("disconnected request emitted a response")

        await Gateway(None, engine=engine)(
            {"type": "http", "path": "/v1/echo", "method": "GET", "headers": []}, receive, send
        )
        assert stopped.is_set()
        assert engine.pool.snapshot()["inflight"] == 0

    asyncio.run(run())


@pytest.mark.parametrize(
    "path,body,status",
    [("/health", b"x", 400), ("/stats", b"x" * 4097, 413), ("/stats?untrusted=1", b"", 400)],
)
def test_admin_routes_also_bound_inputs_without_forwarding_counts(path, body, status):
    async def run():
        app = create_proxy(membership(), transport=PairTransport(), health_interval_ms=2000)
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app), base_url="http://127.0.0.1:18040"
            ) as client,
        ):
            assert (await client.request("GET", path, content=body)).status_code == status
            assert app.state.engine.pool.snapshot()["received"] == 0

    asyncio.run(run())
