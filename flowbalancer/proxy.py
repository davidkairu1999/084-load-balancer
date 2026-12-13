"""Bounded forwarding, health monitor, admission and absolute request deadlines."""

import asyncio
import os
import time
import uuid
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from fastapi.responses import JSONResponse, Response

from .headers import sanitize
from .models import REQUEST_BYTES, RESPONSE_BYTES, UPSTREAM_IDS, Health, Membership, strict_json
from .pool import Pool


class ProxyFailure(ValueError):
    def __init__(self, status, code, upstream_id=None):
        super().__init__(code)
        self.status, self.code, self.upstream_id = status, code, upstream_id


class Disconnected(Exception):
    pass


async def bounded_raw(response, limit):
    body = bytearray()
    async for chunk in response.aiter_raw():
        if len(body) + len(chunk) > limit:
            raise ValueError("upstream body exceeds limit")
        body.extend(chunk)
        await asyncio.sleep(0)
    return bytes(body)


async def watch_disconnect(receive, operation):
    async def disconnected():
        while True:
            event = await receive()
            if event["type"] == "http.disconnect":
                return
            await asyncio.sleep(0)

    work = asyncio.create_task(operation)
    watcher = asyncio.create_task(disconnected())
    try:
        done, _ = await asyncio.wait((work, watcher), return_when=asyncio.FIRST_COMPLETED)
        if watcher in done:
            raise Disconnected
        return work.result()
    finally:
        for task in (work, watcher):
            if not task.done():
                task.cancel()
        await asyncio.gather(work, watcher, return_exceptions=True)


class Engine:
    def __init__(
        self,
        membership,
        *,
        request_timeout_ms=500,
        probe_timeout_ms=200,
        health_interval_ms=200,
        transport=None,
    ):
        if not isinstance(membership, Membership):
            raise ValueError("validated membership required")
        for value, lower, upper in (
            (request_timeout_ms, 50, 2000),
            (probe_timeout_ms, 50, 1000),
            (health_interval_ms, 50, 2000),
        ):
            if type(value) is not int or not lower <= value <= upper:
                raise ValueError("invalid deadline or health interval")
        self.pool = Pool(membership)
        self.request_seconds = request_timeout_ms / 1000
        self.probe_seconds = probe_timeout_ms / 1000
        self.interval_seconds = health_interval_ms / 1000
        self.transport = transport
        self.client = None
        self.monitor = None
        self._probe_locks = {name: asyncio.Lock() for name in UPSTREAM_IDS}

    async def start(self):
        if self.client is not None:
            raise RuntimeError("engine is already started")
        self.client = httpx.AsyncClient(
            trust_env=False,
            follow_redirects=False,
            transport=self.transport,
            timeout=httpx.Timeout(2, connect=0.1),
            limits=httpx.Limits(max_connections=10, max_keepalive_connections=4),
            headers={"Accept-Encoding": "identity"},
        )
        try:
            await self.probe_all()
            self.monitor = asyncio.create_task(self._monitor())
        except BaseException:
            await self.client.aclose()
            self.client = None
            raise

    async def close(self):
        if self.monitor is not None:
            self.monitor.cancel()
            await asyncio.gather(self.monitor, return_exceptions=True)
            self.monitor = None
        if self.client is not None:
            await self.client.aclose()
            self.client = None

    async def _monitor(self):
        while True:
            await asyncio.sleep(self.interval_seconds)
            await self.probe_all()

    async def probe_all(self):
        await asyncio.gather(*(self.probe(name) for name in UPSTREAM_IDS))

    async def probe(self, name):
        async with self._probe_locks[name]:
            await self._probe_once(name)

    async def _probe_once(self, name):
        epoch = self.pool.begin_probe(name)
        try:
            async with asyncio.timeout(self.probe_seconds):
                async with self.client.stream(
                    "GET", self.pool.membership.endpoints[name] + "/health"
                ) as response:
                    sanitize(response.headers.raw)
                    if (
                        response.status_code != 200
                        or response.headers.get("content-encoding", "identity") != "identity"
                        or response.headers.get("content-type", "").split(";")[0]
                        != "application/json"
                    ):
                        raise ValueError("invalid health response")
                    health = Health.model_validate(strict_json(await bounded_raw(response, 2048)))
                    if health.upstream_id != name:
                        raise ValueError("health identity mismatch")
            self.pool.probe_result(name, epoch, health=health)
        except (TimeoutError, httpx.RequestError, ValueError, UnicodeError):
            self.pool.probe_result(name, epoch, error="probe_failed")

    async def forward(self, scope, body, headers):
        selected = self.pool.select()
        if selected is None:
            raise ProxyFailure(503, "no_healthy_upstreams")
        name, url, epoch = selected
        scope["flowbalancer.selected"] = (name, epoch)
        error = "cancelled"
        try:
            async with self.client.stream(
                scope["method"], url + scope["path"], content=body, headers=headers
            ) as response:
                forwarded = sanitize(response.headers.raw)
                if (
                    response.headers.get("content-encoding", "identity").lower() != "identity"
                    or response.status_code < 200
                    or 300 <= response.status_code < 400
                    or response.status_code >= 500
                ):
                    raise ValueError("unsupported upstream response")
                content = await bounded_raw(response, RESPONSE_BYTES)
                error = None
                return response.status_code, content, forwarded
        except httpx.TimeoutException as cause:
            error = "upstream_timeout"
            raise ProxyFailure(504, error, name) from cause
        except httpx.RequestError as cause:
            error = "upstream_transport"
            raise ProxyFailure(502, error, name) from cause
        except (ValueError, UnicodeError) as cause:
            error = "upstream_protocol"
            raise ProxyFailure(502, error, name) from cause
        finally:
            self.pool.forward_result(name, epoch, error=error)


class Gateway:
    def __init__(self, app, *, engine):
        self.app, self.engine = app, engine

    async def control(self, scope, receive, send):
        """Bound admin requests too, without consuming forwarding admission or counters."""
        sent = False

        async def tracked(event):
            nonlocal sent
            if event["type"] == "http.response.start":
                sent = True
            await send(event)

        try:
            async with asyncio.timeout(self.engine.request_seconds):
                if scope["method"] != "GET":
                    raise ProxyFailure(405, "unsupported_method")
                if scope.get("query_string"):
                    raise ProxyFailure(400, "query_not_supported")
                try:
                    sanitize(scope["headers"], request=True)
                except ValueError as cause:
                    raise ProxyFailure(431, "invalid_headers") from cause
                while True:
                    event = await receive()
                    if event["type"] == "http.disconnect":
                        return
                    body = event.get("body", b"")
                    if body:
                        raise ProxyFailure(
                            413 if len(body) > REQUEST_BYTES else 400, "admin_body_not_supported"
                        )
                    if not event.get("more_body", False):
                        break
                    await asyncio.sleep(0)
                await self.app(scope, receive, tracked)
        except (ProxyFailure, TimeoutError) as error:
            if not sent:
                status = error.status if isinstance(error, ProxyFailure) else 408
                code = error.code if isinstance(error, ProxyFailure) else "admin_timeout"
                try:
                    async with asyncio.timeout(0.05):
                        await JSONResponse({"error": {"code": code}}, status_code=status)(
                            scope, receive, tracked
                        )
                except (TimeoutError, OSError):
                    pass

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            return await self.app(scope, receive, send)
        if scope["path"] in {"/health", "/stats"}:
            return await self.control(scope, receive, send)
        started = time.monotonic()
        deadline = asyncio.get_running_loop().time() + self.engine.request_seconds
        token = self.engine.pool.admit()
        sent_headers = False
        stage, outcome = "upload", "internal_error"

        async def tracked_send(event):
            nonlocal sent_headers
            if event["type"] == "http.response.start":
                sent_headers = True
            await send(event)

        async def fail(status, code, upstream_id=None):
            if not sent_headers:
                value = {
                    "code": code,
                    "upstream_id": upstream_id,
                    "elapsed_seconds": time.monotonic() - started,
                }
                try:
                    # After expiry, a short bounded grace permits an informative error response.
                    async with asyncio.timeout(0.05):
                        await JSONResponse({"error": value}, status_code=status)(
                            scope, receive, tracked_send
                        )
                except (TimeoutError, OSError):
                    pass

        if token is None:
            await fail(503, "proxy_busy")
            return
        try:
            async with asyncio.timeout_at(deadline):
                path, method = scope["path"], scope["method"]
                if path not in {"/v1/echo", "/v1/slow"}:
                    raise ProxyFailure(404, "unsupported_route")
                if method not in ({"GET", "POST"} if path == "/v1/echo" else {"GET"}):
                    raise ProxyFailure(405, "unsupported_method")
                if scope.get("query_string"):
                    raise ProxyFailure(400, "query_not_supported")
                try:
                    headers = sanitize(scope["headers"], request=True)
                except ValueError as error:
                    raise ProxyFailure(431, "invalid_headers") from error
                if any(
                    name.lower() == b"content-encoding" and value.lower() != b"identity"
                    for name, value in scope["headers"]
                ):
                    raise ProxyFailure(415, "encoded_request_not_supported")
                body = bytearray()
                while True:
                    event = await receive()
                    if event["type"] == "http.disconnect":
                        raise Disconnected
                    chunk = event.get("body", b"")
                    if len(body) + len(chunk) > REQUEST_BYTES:
                        raise ProxyFailure(413, "request_too_large")
                    body.extend(chunk)
                    if not event.get("more_body", False):
                        break
                    await asyncio.sleep(0)
                if method == "GET" and body:
                    raise ProxyFailure(400, "get_body_not_supported")
                stage = "forward"
                status, content, response_headers = await watch_disconnect(
                    receive, self.engine.forward(scope, bytes(body), headers)
                )
                stage = "send"
                response = Response(content=content, status_code=status)
                response.raw_headers = response_headers + [
                    (b"content-length", str(len(content)).encode())
                ]
                await response(scope, receive, tracked_send)
                outcome = "completed"
        except ProxyFailure as error:
            outcome = (
                "no_healthy"
                if error.code == "no_healthy_upstreams"
                else "timeout"
                if error.status == 504
                else "bad_gateway"
                if error.status == 502
                else "rejected"
            )
            await fail(error.status, error.code, error.upstream_id)
        except TimeoutError:
            outcome = "timeout"
            selected = scope.get("flowbalancer.selected")
            if selected and stage == "forward":
                self.engine.pool.invalidate(*selected, "request_timeout")
            await fail(
                408 if stage == "upload" else 504,
                "upload_timeout" if stage == "upload" else "request_timeout",
                selected[0] if selected else None,
            )
        except Disconnected:
            outcome = "disconnected"
        except asyncio.CancelledError:
            outcome = "disconnected"
            raise
        finally:
            self.engine.pool.finish(token, outcome)


def create_proxy(membership, **settings):
    engine = Engine(membership, **settings)
    generation = uuid.uuid4().hex

    @asynccontextmanager
    async def lifespan(_app):
        await engine.start()
        try:
            yield
        finally:
            await engine.close()

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)
    app.state.engine = engine
    app.add_middleware(Gateway, engine=engine)

    @app.get("/health")
    async def health():
        snapshot = engine.pool.snapshot()
        healthy = [name for name, node in snapshot["upstreams"].items() if node["healthy"]]
        return JSONResponse(
            {
                "status": "ready" if healthy else "degraded",
                "pid": os.getpid(),
                "generation_id": generation,
                "healthy_upstreams": healthy,
            },
            status_code=200 if healthy else 503,
        )

    @app.get("/stats")
    async def stats():
        return {
            "pid": os.getpid(),
            "generation_id": generation,
            "membership_sha256": membership.sha256,
            **engine.pool.snapshot(),
        }

    return app
